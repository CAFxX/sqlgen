-- The read side: sellers and listings are named by the public API (see catalog's 002 migration).

ALTER TABLE sellers.sellers ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE sellers.sellers ADD UNIQUE (tenant_id, public_id);
ALTER TABLE sellers.listings ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE sellers.listings ADD UNIQUE (tenant_id, public_id);

-- Search asks for the cheapest live offers of a variant, within a price range: one index answers
-- both, and replaces the price-ordered listing page of the first version.
DROP INDEX sellers.listings_by_variant;
DROP INDEX sellers.listings_storefront;
CREATE INDEX listings_by_variant ON sellers.listings (tenant_id, variant_id, price_minor, id)
    WHERE state = 'published';

-- Prices are bounded (a thousand million million minor units), so that no arithmetic over them,
-- such as the width of a price band, can overflow.
ALTER TABLE sellers.listings ADD CONSTRAINT listings_price_bounded
    CHECK (price_minor <= 1000000000000000);
