-- The read side. Entities named by the public API get a public id: a UUID (version 7, so it sorts
-- by creation) that is unique per marketplace; the bigint keys never leave the application. Brands
-- and attributes are named by their natural keys (slug, key) and need none.

ALTER TABLE catalog.categories ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE catalog.categories ADD UNIQUE (tenant_id, public_id);
ALTER TABLE catalog.products ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE catalog.products ADD UNIQUE (tenant_id, public_id);
ALTER TABLE catalog.variants ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE catalog.variants ADD UNIQUE (tenant_id, public_id);

-- Titles are sort keys that travel inside page cursors, so they are bounded.
ALTER TABLE catalog.products ADD CONSTRAINT products_title_length
    CHECK (char_length(title) <= 200);

-- Brand slugs travel back as search filters, which are bounded.
ALTER TABLE catalog.brands ADD CONSTRAINT brands_slug_length CHECK (char_length(slug) <= 64);

-- numeric holds NaN, which no range filter or facet of a decimal attribute can answer.
ALTER TABLE catalog.product_attribute_values ADD CONSTRAINT product_attribute_values_decimal_number
    CHECK (dec_value <> 'NaN');

-- Pages of search results are sorted after the join with the offers, so the title index of the
-- first version served nothing any more.
DROP INDEX catalog.products_by_title;

-- Attribute filters find products by attribute and value.
CREATE INDEX product_attribute_values_bool ON catalog.product_attribute_values
    (tenant_id, attribute_id, bool_value) WHERE bool_value IS NOT NULL;
