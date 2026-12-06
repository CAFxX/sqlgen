-- pricing: the history of a listing's price, promotions, coupons and their redemptions.
--
-- A listing carries the seller's asking price (sellers.listings.price_minor, which search shows);
-- pricing records how that price changed over time, so that "the price at time t" has an answer
-- (an order, a refund, a dispute), and what a buyer is offered on top of it. Money is integer
-- minor units of the marketplace's one currency.
--
-- Pricing references the key tables sellers.listings and sellers.sellers (never deleted, only
-- ended or closed) and tenants.parties (the buyer who redeems a coupon).

CREATE SCHEMA pricing;
GRANT USAGE ON SCHEMA pricing TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA pricing GRANT SELECT, INSERT, UPDATE
    ON TABLES TO marketplace_app, marketplace_operator;

-- Exclusion constraints on a scalar column and a range need a GiST operator class for the scalar.
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- ---- Price history ----

-- One row per period in which a listing had a price: [from, to), `to` open for the current one.
-- The database refuses overlapping periods of one listing, so "the price at t" is at most one row.
CREATE TABLE pricing.listing_prices (
    tenant_id   bigint      NOT NULL,
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    listing_id  bigint      NOT NULL,
    period      tstzrange   NOT NULL,
    price_minor bigint      NOT NULL CHECK (price_minor >= 0),
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, listing_id) REFERENCES sellers.listings (tenant_id, id),
    CONSTRAINT listing_prices_period_is_proper CHECK (
        NOT isempty(period) AND NOT lower_inf(period) AND lower_inc(period)
        AND NOT upper_inc(period)),
    CONSTRAINT listing_prices_do_not_overlap EXCLUDE USING gist (
        tenant_id WITH =, listing_id WITH =, period WITH &&)
);

-- History is append-only: a period that began is never changed except to end it, and an ended
-- one is never changed (the change that ends it opens the next period).
CREATE FUNCTION pricing.keep_price_history() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE'
        AND NEW.tenant_id = OLD.tenant_id AND NEW.listing_id = OLD.listing_id
        AND NEW.price_minor = OLD.price_minor AND lower(NEW.period) = lower(OLD.period)
        AND upper_inf(OLD.period) AND NOT upper_inf(NEW.period) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'price history is append-only: a period may only be ended'
        USING ERRCODE = 'insufficient_privilege';
END
$$;
CREATE TRIGGER listing_prices_append_only BEFORE UPDATE OR DELETE ON pricing.listing_prices
    FOR EACH ROW EXECUTE FUNCTION pricing.keep_price_history();
CREATE TRIGGER listing_prices_no_truncate BEFORE TRUNCATE ON pricing.listing_prices
    FOR EACH STATEMENT EXECUTE FUNCTION pricing.keep_price_history();

-- ---- Promotions and coupons ----

-- What a promotion takes off a price: a share of it (basis points) or a fixed amount, never more
-- than the price. Rounded down, in the seller's favour. The one definition of the arithmetic:
-- Discount.Of in Go computes the same (TestDiscountAgreesWithTheDatabase). div() is the exact
-- integer quotient: numeric division rounds its result (past 16 digits, to the next integer).
CREATE FUNCTION pricing.discount(kind text, percent_bps int, amount_minor bigint,
    price_minor bigint) RETURNS bigint
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$
    SELECT CASE kind
        WHEN 'percent' THEN div(price_minor::numeric * percent_bps, 10000)::bigint
        ELSE least(amount_minor, price_minor)
    END
$$;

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
-- The writers of one marketplace's promotions take turns (platform.lock_for_check).
CREATE FUNCTION pricing.limit_automatic_promotions() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM platform.lock_for_check('pricing.promotions', NEW.tenant_id);
    IF (SELECT count(*) FROM pricing.promotions p WHERE p.tenant_id = NEW.tenant_id
            AND NOT p.needs_coupon AND p.status = 'active') > 20 THEN
        RAISE EXCEPTION 'a marketplace has at most 20 automatic promotions at a time'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'too_many_automatic_promotions';
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER promotions_automatic_are_few AFTER INSERT OR UPDATE OF status, needs_coupon
    ON pricing.promotions
    FOR EACH ROW WHEN (NOT NEW.needs_coupon AND NEW.status = 'active')
    EXECUTE FUNCTION pricing.limit_automatic_promotions();

-- A coupon is a code for a promotion that needs one, with limits: how many redemptions in all
-- (NULL: unlimited) and how many by one party. redeemed_count is the number of redemptions,
-- kept by the statement that redeems; the database refuses it past its limit.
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
    FOREIGN KEY (tenant_id, promotion_id, needs_coupon) REFERENCES pricing.promotions
        (tenant_id, id, needs_coupon),
    CONSTRAINT coupons_redemptions_within_limit CHECK (
        max_redemptions IS NULL OR redeemed_count <= max_redemptions)
);
CREATE INDEX coupons_by_promotion ON pricing.coupons (tenant_id, promotion_id);

-- One row per redemption: who, which coupon, and what for (reference: the checkout that redeemed
-- it, which cannot redeem the same coupon twice).
CREATE TABLE pricing.redemptions (
    tenant_id   bigint      NOT NULL,
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    coupon_id   bigint      NOT NULL,
    party_id    bigint      NOT NULL,
    reference   text        NOT NULL CHECK (reference <> '' AND char_length(reference) <= 100),
    redeemed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, coupon_id, reference),
    FOREIGN KEY (tenant_id, coupon_id) REFERENCES pricing.coupons (tenant_id, id),
    FOREIGN KEY (tenant_id, party_id) REFERENCES tenants.parties (tenant_id, id)
);
CREATE INDEX redemptions_by_party ON pricing.redemptions (tenant_id, coupon_id, party_id);

-- The per-party limit as a constraint: no statement can leave a party with more redemptions of a
-- coupon than the coupon allows, whichever statement writes them. The coupon row is locked first,
-- so the count sees the redemptions that other transactions committed while this one waited
-- (READ COMMITTED: every statement of the trigger takes a fresh snapshot after the lock).
CREATE FUNCTION pricing.limit_redemptions_per_party() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_limit int;
BEGIN
    SELECT c.max_per_party INTO v_limit FROM pricing.coupons c
        WHERE c.tenant_id = NEW.tenant_id AND c.id = NEW.coupon_id FOR NO KEY UPDATE;
    IF (SELECT count(*) FROM pricing.redemptions r WHERE r.tenant_id = NEW.tenant_id
            AND r.coupon_id = NEW.coupon_id AND r.party_id = NEW.party_id) > v_limit THEN
        RAISE EXCEPTION 'party % has redeemed coupon % at its limit of %', NEW.party_id,
            NEW.coupon_id, v_limit
            USING ERRCODE = 'check_violation', CONSTRAINT = 'redemptions_within_party_limit';
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER redemptions_within_party_limit AFTER INSERT ON pricing.redemptions
    FOR EACH ROW EXECUTE FUNCTION pricing.limit_redemptions_per_party();

-- Redemptions are a record: never changed, never removed.
CREATE FUNCTION pricing.refuse_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'redemptions are append-only' USING ERRCODE = 'insufficient_privilege';
END
$$;
CREATE TRIGGER redemptions_append_only BEFORE UPDATE OR DELETE ON pricing.redemptions
    FOR EACH ROW EXECUTE FUNCTION pricing.refuse_change();
CREATE TRIGGER redemptions_no_truncate BEFORE TRUNCATE ON pricing.redemptions
    FOR EACH STATEMENT EXECUTE FUNCTION pricing.refuse_change();
REVOKE UPDATE ON pricing.redemptions FROM marketplace_app, marketplace_operator;

SELECT platform.enable_tenant_rls(t) FROM unnest(ARRAY['pricing.listing_prices',
    'pricing.promotions', 'pricing.coupons', 'pricing.redemptions']::regclass[]) AS t;
