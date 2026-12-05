-- The read side. Entities named by the public API get a public id: a UUID (version 7, so it sorts
-- by creation) that is unique per marketplace; the bigint keys never leave the application. Brands
-- and attributes are named by their natural keys (slug, key) and need none.

ALTER TABLE catalog.categories ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE catalog.categories ADD UNIQUE (tenant_id, public_id);
ALTER TABLE catalog.products ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE catalog.products ADD UNIQUE (tenant_id, public_id);
ALTER TABLE catalog.variants ADD COLUMN public_id uuid NOT NULL DEFAULT uuidv7();
ALTER TABLE catalog.variants ADD UNIQUE (tenant_id, public_id);

-- When the product went on sale; NULL for one that never did. A retired product that was on sale
-- is still named where it is part of something (a bundle); one that never was stays unannounced.
ALTER TABLE catalog.products ADD COLUMN activated_at timestamptz;
-- The first version recorded no such time: every active product went on sale, and a retired one
-- with a variant (which going on sale requires) is taken to have; updated_at is the latest that can
-- have been. Row-level security, forced on the owner too, is lifted for the one statement: the
-- migration runs under no tenant.
ALTER TABLE catalog.products NO FORCE ROW LEVEL SECURITY;
ALTER TABLE catalog.variants NO FORCE ROW LEVEL SECURITY;
UPDATE catalog.products p SET activated_at = p.updated_at
WHERE p.status = 'active' OR p.status = 'retired' AND EXISTS (
    SELECT 1 FROM catalog.variants v WHERE v.tenant_id = p.tenant_id AND v.product_id = p.id);
ALTER TABLE catalog.products FORCE ROW LEVEL SECURITY;
ALTER TABLE catalog.variants FORCE ROW LEVEL SECURITY;
-- Titles and creation times are sort keys that travel inside page cursors, so they are bounded.
ALTER TABLE catalog.products ADD CONSTRAINT products_title_length
    CHECK (char_length(title) <= 200);
ALTER TABLE catalog.products ADD CONSTRAINT products_created_at_bounded
    CHECK (created_at BETWEEN '1970-01-01 00:00:00+00' AND '9999-01-01 00:00:00+00');

-- What pages and facets show travels back as search filters, which are bounded (catalog.HasOption,
-- catalog.IsBrandSlug): brand slugs, attribute keys, and the values of options and of free text.
ALTER TABLE catalog.brands ADD CONSTRAINT brands_slug_length CHECK (char_length(slug) <= 64);
ALTER TABLE catalog.attribute_definitions ADD CONSTRAINT attribute_definitions_key_length
    CHECK (char_length(key) <= 64);
ALTER TABLE catalog.attribute_options ADD CONSTRAINT attribute_options_value_length
    CHECK (octet_length(value) <= 64);
ALTER TABLE catalog.product_attribute_values ADD CONSTRAINT product_attribute_values_text_length
    CHECK (octet_length(text_value) BETWEEN 1 AND 64);

-- numeric holds NaN, which no range filter or facet of a decimal attribute can answer.
ALTER TABLE catalog.product_attribute_values ADD CONSTRAINT product_attribute_values_decimal_number
    CHECK (dec_value <> 'NaN');

-- Pages of search results are sorted after the join with the offers, so the title index of the
-- first version served nothing any more.
DROP INDEX catalog.products_by_title;

-- Attribute filters find products by attribute and value.
CREATE INDEX product_attribute_values_bool ON catalog.product_attribute_values
    (tenant_id, attribute_id, bool_value) WHERE bool_value IS NOT NULL;
