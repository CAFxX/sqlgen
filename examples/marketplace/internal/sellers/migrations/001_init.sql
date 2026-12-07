-- sellers: seller accounts, their single fulfillment location and their listings.
--
-- A seller is a party of the tenants module (a person or an organization): sellers.party_id
-- references the key table tenants.parties. A listing is a seller's offer of a catalog variant:
-- listings.variant_id references the key table catalog.variants. The listing's price is the
-- seller's asking price in the marketplace's currency, in integer minor units; effective-dated
-- prices and promotions are the pricing module's, later.

CREATE SCHEMA sellers;
GRANT USAGE ON SCHEMA sellers TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA sellers GRANT SELECT, INSERT, UPDATE, DELETE
    ON TABLES TO marketplace_app, marketplace_operator;

CREATE TABLE sellers.sellers (
    tenant_id        bigint      NOT NULL REFERENCES tenants.tenants (id),
    id               bigint      GENERATED ALWAYS AS IDENTITY,
    party_id         bigint      NOT NULL,
    slug             text        NOT NULL CHECK (slug ~ '^[a-z0-9][a-z0-9-]*$'),
    status           text        NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'active', 'suspended', 'closed')),
    suspended_reason text,
    suspended_at     timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, slug),
    UNIQUE (tenant_id, party_id),
    FOREIGN KEY (tenant_id, party_id) REFERENCES tenants.parties (tenant_id, id),
    CONSTRAINT sellers_suspension_is_explained CHECK (
        (status = 'suspended') = (suspended_reason IS NOT NULL AND suspended_at IS NOT NULL))
);

-- One fulfillment location per seller: the seller id is the whole key.
CREATE TABLE sellers.fulfillment_locations (
    tenant_id    bigint NOT NULL,
    seller_id    bigint NOT NULL,
    country      text   NOT NULL CHECK (country ~ '^[A-Z]{2}$'),
    region       text   NOT NULL DEFAULT '',
    city         text   NOT NULL CHECK (city <> ''),
    postal_code  text   NOT NULL CHECK (postal_code <> ''),
    address_line text   NOT NULL CHECK (address_line <> ''),
    PRIMARY KEY (tenant_id, seller_id),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.sellers (tenant_id, id)
);

CREATE TABLE sellers.listings (
    tenant_id    bigint      NOT NULL,
    id           bigint      GENERATED ALWAYS AS IDENTITY,
    seller_id    bigint      NOT NULL,
    variant_id   bigint      NOT NULL,
    seller_sku   text        NOT NULL CHECK (seller_sku <> ''),
    condition    text        NOT NULL
        CHECK (condition IN ('new', 'like_new', 'used', 'refurbished')),
    price_minor  bigint      NOT NULL CHECK (price_minor >= 0),
    state        text        NOT NULL DEFAULT 'draft'
        CHECK (state IN ('draft', 'published', 'paused', 'ended')),
    published_at timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, seller_id, seller_sku),
    UNIQUE (tenant_id, seller_id, variant_id, condition),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.sellers (tenant_id, id),
    FOREIGN KEY (tenant_id, variant_id) REFERENCES catalog.variants (tenant_id, id),
    CONSTRAINT listings_published_has_a_date CHECK (state <> 'published'
        OR published_at IS NOT NULL)
);
CREATE INDEX listings_storefront ON sellers.listings (tenant_id, price_minor, id)
    WHERE state = 'published';
CREATE INDEX listings_by_variant ON sellers.listings (tenant_id, variant_id)
    WHERE state = 'published';
-- A seller's listings, with their state to read but not to search by: as a key column, the state
-- lets a planner that believes the table tiny find a listing by id among all the published ones
-- of the tenant (a skip scan over the sellers), which costs the marketplace instead of the key's
-- one probe (pricing's TestQuoteWorkIsPerQuotedListing).
CREATE INDEX listings_by_seller ON sellers.listings (tenant_id, seller_id) INCLUDE (state);

-- A published listing needs an active seller, but no constraint says so: the sellers module's
-- statements publish only for an active seller (holding the seller row FOR SHARE) and pause a
-- seller's listings when they suspend it (holding the row FOR UPDATE); see ARCHITECTURE.md, "What
-- the database guarantees".

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE sellers.sellers ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON sellers.sellers
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE sellers.fulfillment_locations ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON sellers.fulfillment_locations
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE sellers.listings ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON sellers.listings
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
