-- catalog: brands, the category tree, products, variants, typed attributes (EAV), the product
-- relation graph and images. Every table carries tenant_id and is protected by row-level security
-- (platform.enable_tenant_rls).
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
-- is a tree; the trigger below keeps it acyclic under concurrent moves.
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

-- A move is legal when the new parent is not the category itself or one of its descendants.
-- Checking that in a trigger is not enough on its own: two concurrent moves (A under B, B under A)
-- each look fine against a tree that does not yet contain the other, and both commit. Every
-- re-parenting of a tenant therefore takes one transaction-scoped advisory lock first, so the
-- second move runs its check after the first has committed and sees its result (READ COMMITTED
-- gives every statement of the trigger a fresh snapshot). That is why the check refuses any other
-- isolation level: under REPEATABLE READ or SERIALIZABLE the second transaction would check against
-- its old snapshot (SQLSTATE 40001, which a retry policy re-runs on a fresh one).
CREATE FUNCTION catalog.forbid_category_cycle() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('catalog.categories', NEW.tenant_id));
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'category moves need READ COMMITTED: the check must see the moves that '
            'committed while it waited'
            USING ERRCODE = 'serialization_failure';
    END IF;
    IF EXISTS (
        WITH RECURSIVE up AS (
            SELECT c.id, c.parent_id FROM catalog.categories c WHERE c.tenant_id = NEW.tenant_id
                AND c.id = NEW.parent_id
            UNION
            SELECT c.id, c.parent_id FROM catalog.categories c JOIN up
                ON c.tenant_id = NEW.tenant_id AND c.id = up.parent_id
        )
        SELECT 1 FROM up WHERE up.id = NEW.id
    ) THEN
        RAISE EXCEPTION 'category % cannot move under its own descendant %', NEW.id, NEW.parent_id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'categories_acyclic';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER categories_acyclic BEFORE UPDATE OF parent_id ON catalog.categories
    FOR EACH ROW WHEN (NEW.parent_id IS NOT NULL AND NEW.parent_id IS DISTINCT FROM OLD.parent_id)
    EXECUTE FUNCTION catalog.forbid_category_cycle();

-- The category and every ancestor of it.
CREATE FUNCTION catalog.category_lineage(p_tenant bigint, p_category bigint) RETURNS SETOF bigint
    LANGUAGE sql STABLE
    AS $$
    WITH RECURSIVE up AS (
        SELECT c.id, c.parent_id FROM catalog.categories c WHERE c.tenant_id = p_tenant
            AND c.id = p_category
        UNION ALL
        SELECT c.id, c.parent_id FROM catalog.categories c JOIN up ON c.tenant_id = p_tenant
            AND c.id = up.parent_id
    )
    SELECT id FROM up
$$;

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
-- foreign key cannot say that, so triggers do: when a value is written, when a product changes
-- category, when a category is moved (every product of its subtree) and when a definition would
-- change category (never). Writers of values and products take the tenant's category lock in SHARED
-- mode, category moves in exclusive mode (forbid_category_cycle), so a move and a value written for
-- a product below it cannot both pass their checks.
CREATE FUNCTION catalog.attribute_applies(p_tenant bigint, p_attribute bigint, p_category bigint)
    RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT 1 FROM catalog.attribute_definitions d
        WHERE d.tenant_id = p_tenant AND d.id = p_attribute
          AND d.category_id IN (SELECT catalog.category_lineage(p_tenant, p_category))
    )
$$;

CREATE FUNCTION catalog.check_value_applies() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('catalog.categories', NEW.tenant_id));
    IF NOT catalog.attribute_applies(NEW.tenant_id, NEW.attribute_id,
        (SELECT p.category_id FROM catalog.products p WHERE p.tenant_id = NEW.tenant_id
            AND p.id = NEW.product_id FOR SHARE)) THEN
        RAISE EXCEPTION 'attribute % does not apply to the category of product %', NEW.attribute_id,
            NEW.product_id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'product_attribute_values_applies';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER product_attribute_values_applies AFTER INSERT OR UPDATE OF attribute_id, product_id
    ON catalog.product_attribute_values
    FOR EACH ROW EXECUTE FUNCTION catalog.check_value_applies();

CREATE FUNCTION catalog.check_category_keeps_values() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('catalog.categories', NEW.tenant_id));
    IF EXISTS (
        SELECT 1 FROM catalog.product_attribute_values v
        WHERE v.tenant_id = NEW.tenant_id AND v.product_id = NEW.id
          AND NOT catalog.attribute_applies(NEW.tenant_id, v.attribute_id, NEW.category_id)
    ) THEN
        RAISE EXCEPTION 'product % has attribute values that do not apply to category %', NEW.id,
            NEW.category_id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'products_category_keeps_values';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER products_category_keeps_values AFTER UPDATE OF category_id ON catalog.products
    FOR EACH ROW WHEN (NEW.category_id IS DISTINCT FROM OLD.category_id)
    EXECUTE FUNCTION catalog.check_category_keeps_values();

CREATE FUNCTION catalog.check_move_keeps_values() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- forbid_category_cycle (BEFORE) already holds the tenant's exclusive category lock.
    IF EXISTS (
        WITH RECURSIVE below AS (
            SELECT c.id FROM catalog.categories c WHERE c.tenant_id = NEW.tenant_id
                AND c.id = NEW.id
            UNION
            SELECT c.id FROM catalog.categories c JOIN below b ON c.tenant_id = NEW.tenant_id
                AND c.parent_id = b.id
        )
        SELECT 1 FROM catalog.products p
        JOIN catalog.product_attribute_values v ON v.tenant_id = p.tenant_id AND v.product_id = p.id
        WHERE p.tenant_id = NEW.tenant_id AND p.category_id IN (SELECT id FROM below)
          AND NOT catalog.attribute_applies(p.tenant_id, v.attribute_id, p.category_id)
    ) THEN
        RAISE EXCEPTION 'moving category % would leave products with attribute values that no '
            'longer apply', NEW.id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'categories_move_keeps_values';
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER categories_move_keeps_values AFTER UPDATE OF parent_id ON catalog.categories
    FOR EACH ROW WHEN (NEW.parent_id IS DISTINCT FROM OLD.parent_id)
    EXECUTE FUNCTION catalog.check_move_keeps_values();

CREATE FUNCTION catalog.refuse_definition_move() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'an attribute definition stays in its category (define a new attribute instead)'
        USING ERRCODE = 'check_violation', CONSTRAINT = 'attribute_definitions_category_is_fixed';
END
$$;
CREATE TRIGGER attribute_definitions_category_is_fixed BEFORE UPDATE OF category_id
    ON catalog.attribute_definitions
    FOR EACH ROW WHEN (NEW.category_id IS DISTINCT FROM OLD.category_id)
    EXECUTE FUNCTION catalog.refuse_definition_move();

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
CREATE INDEX product_relations_incoming ON catalog.product_relations (tenant_id, to_product_id,
    relation);

SELECT platform.enable_tenant_rls(t) FROM unnest(ARRAY[
    'catalog.brands', 'catalog.categories', 'catalog.products', 'catalog.variants',
    'catalog.product_images', 'catalog.attribute_definitions', 'catalog.attribute_options',
    'catalog.product_attribute_values',
    'catalog.product_relations']::regclass[]) AS t;
