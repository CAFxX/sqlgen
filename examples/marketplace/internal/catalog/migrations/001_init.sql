-- catalog: brands, the category tree, products, variants, typed attributes (EAV), the product
-- relation graph and images. Every table carries tenant_id and is protected by row-level security
-- (see platform/migrations/001_tenant_context.sql).
--
-- Key tables other modules may reference with a foreign key (see ARCHITECTURE.md, "Cross-module
-- foreign keys"):
-- catalog.products (tenant_id, id) catalog.variants (tenant_id, id) catalog.categories (tenant_id,
-- id) Their keys never change and rows are retired (status), never deleted.

CREATE SCHEMA catalog;
GRANT USAGE ON SCHEMA catalog TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA catalog GRANT SELECT, INSERT, UPDATE, DELETE
    ON TABLES TO marketplace_app, marketplace_operator;

CREATE TABLE catalog.brands (
    tenant_id bigint NOT NULL REFERENCES tenants.tenants (id),
    id        bigint GENERATED ALWAYS AS IDENTITY,
    slug      text   NOT NULL CHECK (slug ~ '^[a-z0-9][a-z0-9-]*$'),
    name      text   NOT NULL CHECK (name <> ''),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, slug)
);

-- The category tree is an adjacency list (parent_id). A category has one parent, so the structure
-- is a tree, and no constraint keeps it acyclic: the module's MoveCategory does, under a per-tenant
-- lock (ARCHITECTURE.md, "What the database guarantees"). The queries that walk the tree end on a
-- cycle (UNION, or CYCLE where a row carries its depth), so one written around the module cannot
-- make them loop.
CREATE TABLE catalog.categories (
    tenant_id bigint NOT NULL REFERENCES tenants.tenants (id),
    id        bigint GENERATED ALWAYS AS IDENTITY,
    parent_id bigint,
    slug      text   NOT NULL CHECK (slug ~ '^[a-z0-9][a-z0-9-]*$'),
    name      text   NOT NULL CHECK (name <> ''),
    position  int    NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, slug),
    FOREIGN KEY (tenant_id, parent_id) REFERENCES catalog.categories (tenant_id, id),
    CONSTRAINT categories_not_own_parent CHECK (parent_id IS DISTINCT FROM id)
);
CREATE INDEX categories_children ON catalog.categories (tenant_id, parent_id, position, id);

CREATE TABLE catalog.products (
    tenant_id   bigint      NOT NULL REFERENCES tenants.tenants (id),
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    slug        text        NOT NULL CHECK (slug ~ '^[a-z0-9][a-z0-9-]*$'),
    title       text        NOT NULL CHECK (title <> ''),
    description text        NOT NULL DEFAULT '',
    brand_id    bigint,
    category_id bigint      NOT NULL,
    status      text        NOT NULL DEFAULT 'draft'
                            CHECK (status IN ('draft', 'active', 'retired')),
    -- Genuinely free-form data (import provenance, editorial flags): never something a query
    -- filters on.
    metadata    jsonb       NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(metadata) = 'object'),
    search      tsvector    GENERATED ALWAYS AS
                            (to_tsvector('simple', title || ' ' || description)) STORED,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, slug),
    FOREIGN KEY (tenant_id, brand_id) REFERENCES catalog.brands (tenant_id, id),
    FOREIGN KEY (tenant_id, category_id) REFERENCES catalog.categories (tenant_id, id)
);
CREATE INDEX products_by_category ON catalog.products (tenant_id, category_id, id);
CREATE INDEX products_by_brand ON catalog.products (tenant_id, brand_id) WHERE brand_id IS NOT NULL;
CREATE INDEX products_by_title ON catalog.products (tenant_id, title, id) WHERE status = 'active';
CREATE INDEX products_search ON catalog.products USING gin (search);

-- Variants are relational: what the buyer actually chooses between (colour, size) is never hidden
-- in EAV.
CREATE TABLE catalog.variants (
    tenant_id  bigint NOT NULL,
    id         bigint GENERATED ALWAYS AS IDENTITY,
    product_id bigint NOT NULL,
    sku        text   NOT NULL CHECK (sku ~ '^[A-Z0-9][A-Z0-9._-]*$'),
    color      text,
    size       text,
    gtin       text   CHECK (gtin ~ '^[0-9]{8,14}$'),
    weight_g   int    CHECK (weight_g > 0),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, sku),
    -- one variant of a product per colour and size (either may be absent)
    CONSTRAINT variants_one_per_options
        UNIQUE NULLS NOT DISTINCT (tenant_id, product_id, color, size),
    FOREIGN KEY (tenant_id, product_id) REFERENCES catalog.products (tenant_id, id)
);

CREATE TABLE catalog.product_images (
    tenant_id  bigint  NOT NULL,
    id         bigint  GENERATED ALWAYS AS IDENTITY,
    product_id bigint  NOT NULL,
    url        text    NOT NULL CHECK (url ~ '^https?://'),
    alt        text    NOT NULL DEFAULT '',
    position   int     NOT NULL CHECK (position >= 0),
    is_primary boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, product_id, position),
    FOREIGN KEY (tenant_id, product_id) REFERENCES catalog.products (tenant_id, id)
);
-- At most one primary image per product.
CREATE UNIQUE INDEX product_images_one_primary ON catalog.product_images (tenant_id, product_id)
    WHERE is_primary;

-- ---- Typed EAV: attributes belong to a category and apply to its whole subtree ----

CREATE TABLE catalog.attribute_definitions (
    tenant_id     bigint  NOT NULL,
    id            bigint  GENERATED ALWAYS AS IDENTITY,
    category_id   bigint  NOT NULL,
    key           text    NOT NULL CHECK (key ~ '^[a-z][a-z0-9_]*$'),
    label         text    NOT NULL CHECK (label <> ''),
    value_type    text    NOT NULL
                          CHECK (value_type IN ('text', 'integer', 'decimal', 'boolean', 'enum')),
    unit          text,
    is_required   boolean NOT NULL DEFAULT false,
    is_filterable boolean NOT NULL DEFAULT true,
    position      int     NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, key),
    -- Referenced by the values below: a value cannot claim another type than its definition's.
    UNIQUE (tenant_id, id, value_type),
    FOREIGN KEY (tenant_id, category_id) REFERENCES catalog.categories (tenant_id, id)
);

CREATE INDEX attribute_definitions_by_category ON catalog.attribute_definitions (tenant_id,
    category_id);

CREATE TABLE catalog.attribute_options (
    tenant_id    bigint NOT NULL,
    id           bigint GENERATED ALWAYS AS IDENTITY,
    attribute_id bigint NOT NULL,
    -- Only enum attributes have options: the constant plus the composite foreign key prove it.
    value_type   text   NOT NULL DEFAULT 'enum' CHECK (value_type = 'enum'),
    value        text   NOT NULL CHECK (value <> ''),
    label        text   NOT NULL CHECK (label <> ''),
    position     int    NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, attribute_id, value),
    UNIQUE (tenant_id, attribute_id, id),
    FOREIGN KEY (tenant_id, attribute_id, value_type) REFERENCES catalog.attribute_definitions
        (tenant_id, id, value_type)
);

-- One typed value per product and attribute: the discriminator selects the one column that is set,
-- and the foreign keys tie the discriminator to the definition and an enum option to the same
-- attribute.
CREATE TABLE catalog.product_attribute_values (
    tenant_id    bigint        NOT NULL,
    product_id   bigint        NOT NULL,
    attribute_id bigint        NOT NULL,
    value_type   text          NOT NULL,
    text_value   text,
    int_value    bigint,
    dec_value    numeric(18, 4),
    bool_value   boolean,
    option_id    bigint,
    PRIMARY KEY (tenant_id, product_id, attribute_id),
    FOREIGN KEY (tenant_id, product_id) REFERENCES catalog.products (tenant_id, id),
    FOREIGN KEY (tenant_id, attribute_id, value_type) REFERENCES catalog.attribute_definitions
        (tenant_id, id, value_type),
    FOREIGN KEY (tenant_id, attribute_id, option_id) REFERENCES catalog.attribute_options
        (tenant_id, attribute_id, id),
    CONSTRAINT product_attribute_values_one_typed_column CHECK (
        num_nonnulls(text_value, int_value, dec_value, bool_value, option_id) = 1
            AND CASE value_type
            WHEN 'text'    THEN text_value IS NOT NULL
            WHEN 'integer' THEN int_value  IS NOT NULL
            WHEN 'decimal' THEN dec_value  IS NOT NULL
            WHEN 'boolean' THEN bool_value IS NOT NULL
            WHEN 'enum'    THEN option_id  IS NOT NULL
            ELSE false END)
);
CREATE INDEX product_attribute_values_int  ON catalog.product_attribute_values
    (tenant_id, attribute_id, int_value) WHERE int_value IS NOT NULL;
CREATE INDEX product_attribute_values_dec  ON catalog.product_attribute_values
    (tenant_id, attribute_id, dec_value) WHERE dec_value IS NOT NULL;
CREATE INDEX product_attribute_values_enum ON catalog.product_attribute_values
    (tenant_id, attribute_id, option_id) WHERE option_id IS NOT NULL;

-- A value is only valid for a product whose category is the attribute's category or below it. A
-- foreign key cannot say that, so the module's statements do (SetAttributes, ImportProducts,
-- MoveCategory: ARCHITECTURE.md, "What the database guarantees").
--
-- What a definition applies to is fixed by its category, so that category never changes: the
-- application roles may update every column of a definition but that one (an UPDATE privilege per
-- column; INSERT stays table-wide). The grant names the columns, so a column that a later migration
-- adds to the table is updatable by nobody until that migration grants it
-- (TestEveryTenantTableFollowsTheTenancyRules checks that none was forgotten).
REVOKE UPDATE ON catalog.attribute_definitions FROM marketplace_app, marketplace_operator;
GRANT UPDATE (key, label, value_type, unit, is_required, is_filterable, position)
    ON catalog.attribute_definitions TO marketplace_app, marketplace_operator;

-- ---- Product relation graph: typed edges with real foreign keys ----
-- (from) <relation> (to): 'A accessory_to B', 'A replacement_for B', 'A part_of_bundle B' (A is a
-- component of the bundle B, quantity times). compatible_with and substitute_for are symmetric:
-- stored once, smaller id first.

CREATE TABLE catalog.product_relations (
    tenant_id       bigint      NOT NULL,
    from_product_id bigint      NOT NULL,
    to_product_id   bigint      NOT NULL,
    relation        text        NOT NULL CHECK (relation IN
        ('compatible_with', 'replacement_for', 'accessory_to', 'substitute_for', 'part_of_bundle')),
    quantity        int,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, from_product_id, to_product_id, relation),
    FOREIGN KEY (tenant_id, from_product_id) REFERENCES catalog.products (tenant_id, id),
    FOREIGN KEY (tenant_id, to_product_id) REFERENCES catalog.products (tenant_id, id),
    CONSTRAINT product_relations_no_self_loop CHECK (from_product_id <> to_product_id),
    CONSTRAINT product_relations_quantity CHECK (
        (relation = 'part_of_bundle') = (quantity IS NOT NULL)
        AND (quantity IS NULL OR quantity >= 1)),
    CONSTRAINT product_relations_symmetric_once CHECK (
        relation NOT IN ('compatible_with', 'substitute_for') OR from_product_id < to_product_id)
);
-- A walk of bundles asks, product by product, for the links going out of a product (the primary key
-- finds them) or into one (product_relations_incoming does). A probe answered by the other
-- direction's index reads every link of the marketplace, for each product of the walk. Keeping each
-- probe in its own index takes both of the following; neither is enough alone.
--  1. product_relations_incoming leads with to_product_id, deliberately not with tenant_id
--     (ARCHITECTURE.md, Tenancy). Led by tenant_id it also serves, by tenant alone, the probe of
--     the links going out: with one link sampled it costs what the primary key does.
--  2. The planner is told to know nothing of the two products of a link. A sample can say that a
--     product narrows nothing (every link sampled going into one product, say), and PostgreSQL 18
--     then answers the probe of the links going out from product_relations_incoming all the same,
--     by skipping over the values of its first column.
CREATE INDEX product_relations_incoming ON catalog.product_relations (to_product_id, tenant_id,
    relation);
ALTER TABLE catalog.product_relations ALTER COLUMN from_product_id SET STATISTICS 0,
    ALTER COLUMN to_product_id SET STATISTICS 0;

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE catalog.brands ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.brands
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.categories ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.categories
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.products ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.products
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.variants ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.variants
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.product_images ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.product_images
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.attribute_definitions ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.attribute_definitions
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.attribute_options ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.attribute_options
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.product_attribute_values ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.product_attribute_values
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE catalog.product_relations ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON catalog.product_relations
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
