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
CREATE INDEX listings_by_seller ON sellers.listings (tenant_id, seller_id, state);

-- A published listing needs an active seller, at the end of every transaction: suspending a seller
-- must pause (or end) its listings in the same transaction, and a listing cannot be published for a
-- seller that is not active. Deferred, so that a transaction may do both steps in either order.
CREATE FUNCTION sellers.assert_published_listings_have_active_seller() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_seller bigint;
BEGIN
    IF TG_TABLE_NAME = 'sellers' THEN
        v_seller := NEW.id;
    ELSE
        v_seller := NEW.seller_id;
    END IF;
    -- Lock the seller row first: a concurrent suspension (an UPDATE of that row) then waits for
    -- this transaction to finish and pauses the listing this transaction publishes, instead of both
    -- committing (write skew).
    PERFORM 1 FROM sellers.sellers s WHERE s.tenant_id = NEW.tenant_id
        AND s.id = v_seller FOR SHARE;
    IF EXISTS (
        SELECT 1 FROM sellers.listings l
        JOIN sellers.sellers s ON s.tenant_id = l.tenant_id AND s.id = l.seller_id
        WHERE l.tenant_id = NEW.tenant_id AND l.seller_id = v_seller AND l.state = 'published'
            AND s.status <> 'active'
    ) THEN
        RAISE EXCEPTION 'seller % has published listings but is not active', v_seller
            USING ERRCODE = 'check_violation',
                CONSTRAINT = 'published_listings_need_an_active_seller';
    END IF;
    RETURN NULL;
END
$$;
CREATE CONSTRAINT TRIGGER listings_need_an_active_seller AFTER INSERT OR UPDATE OF state, seller_id
    ON sellers.listings
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION sellers.assert_published_listings_have_active_seller();
CREATE CONSTRAINT TRIGGER sellers_keep_listings_valid AFTER UPDATE OF status ON sellers.sellers
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION sellers.assert_published_listings_have_active_seller();

SELECT platform.enable_tenant_rls(t) FROM unnest(ARRAY[
    'sellers.sellers', 'sellers.fulfillment_locations', 'sellers.listings']::regclass[]) AS t;
