-- The write side of what the read side bounds. A product page lists every variant, image and
-- attribute value of the product, and a bundle page lists the bundles the product is part of: the
-- pages are bounded when they are read, and the statements that write these rows keep a counter
-- per product (product_sizes) in step with them, in the same statement. The counters carry the
-- limits as CHECK constraints, so the database refuses a count past a limit whoever the statement
-- is, and two writers of one product take turns on the counter's row. Every constraint here is
-- named, and the facade turns each name into a typed error (catalog.AsBoundError).
--
-- What the database guarantees is that a counter is within its limit; that a counter is the number
-- of rows it counts holds as long as the module's statements are the only writers of those rows.
-- Nothing removes a product's counters (a product is retired, never deleted): the roles of the
-- application may not either, so that a removed row cannot restart a count from zero.

CREATE TABLE catalog.product_sizes (
    tenant_id        bigint NOT NULL,
    product_id       bigint NOT NULL,
    variants         int    NOT NULL DEFAULT 0 CHECK (variants >= 0),
    images           int    NOT NULL DEFAULT 0 CHECK (images >= 0),
    attribute_values int    NOT NULL DEFAULT 0 CHECK (attribute_values >= 0),
    bundles          int    NOT NULL DEFAULT 0 CHECK (bundles >= 0),
    PRIMARY KEY (tenant_id, product_id),
    FOREIGN KEY (tenant_id, product_id) REFERENCES catalog.products (tenant_id, id),
    CONSTRAINT product_has_too_many_variants CHECK (variants <= 100),
    CONSTRAINT product_has_too_many_images CHECK (images <= 20),
    CONSTRAINT product_has_too_many_attribute_values CHECK (attribute_values <= 50),
    -- the bundles a product is part of (relations 'part_of_bundle' that start at it)
    CONSTRAINT product_is_in_too_many_bundles CHECK (bundles <= 50)
);
-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE catalog.product_sizes ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.product_sizes
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
REVOKE DELETE ON catalog.product_sizes FROM marketplace_app, marketplace_operator;

-- What is stored already.
INSERT INTO catalog.product_sizes (tenant_id, product_id, variants, images, attribute_values,
    bundles)
SELECT p.tenant_id, p.id,
       (SELECT count(*) FROM catalog.variants x
        WHERE x.tenant_id = p.tenant_id AND x.product_id = p.id),
       (SELECT count(*) FROM catalog.product_images x
        WHERE x.tenant_id = p.tenant_id AND x.product_id = p.id),
       (SELECT count(*) FROM catalog.product_attribute_values x
        WHERE x.tenant_id = p.tenant_id AND x.product_id = p.id),
       (SELECT count(*) FROM catalog.product_relations x
        WHERE x.tenant_id = p.tenant_id AND x.from_product_id = p.id
            AND x.relation = 'part_of_bundle')
FROM catalog.products p;

-- ---- Exact decimals ----

-- A decimal attribute is stored as written or refused, never rounded: numeric(18,4) rounded
-- silently what had more digits after the point. The bounds are the same.
ALTER TABLE catalog.product_attribute_values ALTER COLUMN dec_value TYPE numeric;
ALTER TABLE catalog.product_attribute_values ADD CONSTRAINT product_attribute_values_decimal_range
    CHECK (scale(dec_value) <= 4 AND abs(dec_value) < 100000000000000);
