-- pricing: the history of a listing's price, promotions, coupons and their redemptions.
--
-- A listing carries the seller's asking price (sellers.listings.price_minor, which search shows);
-- pricing records how that price changed over time, so that "the price at time t" has an answer
-- (an order, a refund, a dispute), and what a buyer is offered on top of it. Money is integer
-- minor units of the marketplace's one currency.
--
-- Pricing references the key tables sellers.listings and sellers.sellers (never deleted, only
-- ended or closed) and tenants.parties (the buyer who redeems a coupon).
--
-- What the database guarantees is what its constraints state: proper periods, at most one open
-- period per listing, limits on counters, privileges. The rules that need more are the module's
-- statements (sqlgen.yaml): the only writers, each keeping a counter and the rows it counts in
-- step in one statement, and the periods of a listing one chain that follows its asking price
-- from the write that set the first one (see FollowAskingPrices).

CREATE SCHEMA pricing;
GRANT USAGE ON SCHEMA pricing TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA pricing GRANT SELECT, INSERT, UPDATE
    ON TABLES TO marketplace_app, marketplace_operator;

-- ---- Price history ----

-- One row per period in which a listing had a price: [from, to), `to` open for the current one.
-- The statements of the module end the open period at the instant they start the next one, so the
-- periods of a listing do not overlap and "the price at t" is at most one row. (An exclusion
-- constraint would say so, but it needs the btree_gist extension, which ships code.) The first
-- period begins when the listing's first asking price was written: before it the listing had no
-- price. The key leads with the listing, which is what a quote and a history probe it by.
CREATE TABLE pricing.listing_prices (
    tenant_id   bigint      NOT NULL,
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    listing_id  bigint      NOT NULL,
    period      tstzrange   NOT NULL,
    price_minor bigint      NOT NULL CHECK (price_minor >= 0),
    PRIMARY KEY (tenant_id, listing_id, id),
    FOREIGN KEY (tenant_id, listing_id) REFERENCES sellers.listings (tenant_id, id),
    CONSTRAINT listing_prices_period_is_proper CHECK (
        NOT isempty(period) AND NOT lower_inf(period) AND lower_inc(period)
        AND NOT upper_inc(period))
);
-- A listing has at most one open period: the second of two changes at one instant, or a change made
-- by a transaction that started before the one in force began, finds it and is refused.
CREATE UNIQUE INDEX listing_prices_one_open ON pricing.listing_prices (tenant_id, listing_id)
    WHERE upper_inf(period);

-- History is append-only: the roles of the application can add a period and change only the end of
-- one (the statements end the open period at the instant of the change and nothing else), and
-- cannot remove one. An ended period is never written again by a statement of the module.
REVOKE UPDATE ON pricing.listing_prices FROM marketplace_app, marketplace_operator;
GRANT UPDATE (period) ON pricing.listing_prices TO marketplace_app, marketplace_operator;

-- ---- Promotions and coupons ----

-- What a promotion takes off a price is a share of it (basis points) or a fixed amount, never more
-- than the price, rounded down in the seller's favour (PricedOffers; an exact big-integer oracle in
-- the tests computes the same).

-- A promotion applies to the listings of one seller or of the whole marketplace, inside a window.
-- Without a coupon it applies by itself (needs_coupon = false); with coupons only to a buyer who
-- redeemed one.
CREATE TABLE pricing.promotions (
    tenant_id    bigint      NOT NULL,
    id           bigint      GENERATED ALWAYS AS IDENTITY,
    name         text        NOT NULL CHECK (name <> '' AND char_length(name) <= 100),
    kind         text        NOT NULL CHECK (kind IN ('percent', 'fixed')),
    percent_bps  int         CHECK (percent_bps BETWEEN 1 AND 10000),
    amount_minor bigint      CHECK (amount_minor > 0),
    seller_id    bigint,
    needs_coupon boolean     NOT NULL,
    period       tstzrange   NOT NULL,
    status       text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'ended')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    -- referenced by coupons: a coupon belongs to a promotion that needs coupons
    UNIQUE (tenant_id, id, needs_coupon),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.sellers (tenant_id, id),
    CONSTRAINT promotions_value_matches_kind CHECK (
        (kind = 'percent') = (percent_bps IS NOT NULL)
        AND (kind = 'fixed') = (amount_minor IS NOT NULL)),
    CONSTRAINT promotions_period_is_proper CHECK (
        NOT isempty(period) AND lower_inc(period) AND NOT upper_inc(period))
);
CREATE INDEX promotions_automatic ON pricing.promotions (tenant_id, id)
    WHERE NOT needs_coupon AND status = 'active';

-- Promotions that apply by themselves are tried for every price on a page: there are few of them.
-- The statements that create or end one count them here, in the same statement.
CREATE TABLE pricing.promotion_counts (
    tenant_id bigint NOT NULL PRIMARY KEY,
    automatic int    NOT NULL DEFAULT 0 CHECK (automatic >= 0),
    CONSTRAINT too_many_automatic_promotions CHECK (automatic <= 20)
);

-- A coupon is a code for a promotion that needs one, with limits: how many redemptions in all
-- (NULL: unlimited) and how many by one party. redeemed_count is the number of redemptions, kept
-- by the statement that records each one; the database refuses it past its limit.
CREATE TABLE pricing.coupons (
    tenant_id       bigint  NOT NULL,
    id              bigint  GENERATED ALWAYS AS IDENTITY,
    promotion_id    bigint  NOT NULL,
    needs_coupon    boolean NOT NULL DEFAULT true CHECK (needs_coupon),
    code            text    NOT NULL CHECK (code ~ '^[A-Z0-9][A-Z0-9_-]{2,31}$'),
    max_redemptions bigint  CHECK (max_redemptions > 0),
    max_per_party   int     NOT NULL DEFAULT 1 CHECK (max_per_party > 0),
    redeemed_count  bigint  NOT NULL DEFAULT 0 CHECK (redeemed_count >= 0),
    status          text    NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'ended')),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, code),
    -- referenced by the counters of the parties, which carry the limit
    UNIQUE (tenant_id, id, max_per_party),
    FOREIGN KEY (tenant_id, promotion_id, needs_coupon) REFERENCES pricing.promotions
        (tenant_id, id, needs_coupon),
    CONSTRAINT coupons_redemptions_within_limit CHECK (
        max_redemptions IS NULL OR redeemed_count <= max_redemptions)
);
CREATE INDEX coupons_by_promotion ON pricing.coupons (tenant_id, promotion_id);

-- One row per redemption: who, which coupon, and what for (reference: the checkout that redeemed
-- it, which cannot redeem the same coupon twice). A redemption whose checkout bought nothing in the
-- end (its payment was not captured) is given back once: returned_at says when, and the counters
-- no longer count it. The row stays.
CREATE TABLE pricing.redemptions (
    tenant_id   bigint      NOT NULL,
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    coupon_id   bigint      NOT NULL,
    party_id    bigint      NOT NULL,
    reference   text        NOT NULL CHECK (reference <> '' AND char_length(reference) <= 100),
    redeemed_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    returned_at timestamptz,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, coupon_id, reference),
    FOREIGN KEY (tenant_id, coupon_id) REFERENCES pricing.coupons (tenant_id, id),
    FOREIGN KEY (tenant_id, party_id) REFERENCES tenants.parties (tenant_id, id)
);
CREATE INDEX redemptions_by_party ON pricing.redemptions (tenant_id, coupon_id, party_id);
CREATE INDEX redemptions_by_reference ON pricing.redemptions (tenant_id, reference);

-- How often each party has redeemed a coupon, with the coupon's limit per party (the foreign key
-- keeps the copy the coupon's). The statement that records a redemption adds one here, and the
-- constraint refuses a party past its share.
CREATE TABLE pricing.coupon_parties (
    tenant_id       bigint NOT NULL,
    coupon_id       bigint NOT NULL,
    party_id        bigint NOT NULL,
    max_per_party   int    NOT NULL,
    redeemed_count  int    NOT NULL CHECK (redeemed_count >= 0),
    PRIMARY KEY (tenant_id, coupon_id, party_id),
    FOREIGN KEY (tenant_id, coupon_id, max_per_party) REFERENCES pricing.coupons
        (tenant_id, id, max_per_party),
    FOREIGN KEY (tenant_id, party_id) REFERENCES tenants.parties (tenant_id, id),
    CONSTRAINT redemptions_within_party_limit CHECK (redeemed_count <= max_per_party)
);

-- Redemptions are a record: the roles of the application can add one, say that it was given back,
-- and change nothing else or remove it.
REVOKE UPDATE ON pricing.redemptions FROM marketplace_app, marketplace_operator;
GRANT UPDATE (returned_at) ON pricing.redemptions TO marketplace_app, marketplace_operator;

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE pricing.listing_prices ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON pricing.listing_prices
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE pricing.promotions ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON pricing.promotions
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE pricing.promotion_counts ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON pricing.promotion_counts
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE pricing.coupons ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON pricing.coupons
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE pricing.coupon_parties ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON pricing.coupon_parties
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE pricing.redemptions ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON pricing.redemptions
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
