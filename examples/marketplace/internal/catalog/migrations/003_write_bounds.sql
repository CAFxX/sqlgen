-- The write side of what the read side bounds. A product page lists every variant, image and
-- attribute of the product, and a bundle page explodes the bundle into its components: the pages
-- are bounded when they are read (catalog.MaxBundleDepth and the others), and the database
-- refuses to store what they would have to cut off. Every constraint here is named, and the facade
-- turns each name into a typed error (catalog.AsBoundError).

-- The category tree takes its lock the same way as the checks below: platform.lock_for_check.
CREATE OR REPLACE FUNCTION catalog.forbid_category_cycle() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM platform.lock_for_check('catalog.categories', NEW.tenant_id);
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

-- ---- Size of a product ----

-- At most TG_ARGV[0] rows of the table per product. Writers of one product's children take turns
-- (a lock per product), so that two of them cannot both see room for the last place.
CREATE FUNCTION catalog.limit_children_of_product() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_count bigint;
BEGIN
    PERFORM platform.lock_for_check('catalog.product_children', NEW.product_id);
    EXECUTE format('SELECT count(*) FROM %s WHERE tenant_id = $1 AND product_id = $2',
        TG_RELID::regclass) INTO v_count USING NEW.tenant_id, NEW.product_id;
    IF v_count > TG_ARGV[0]::bigint THEN
        RAISE EXCEPTION 'product % would have % rows of %, at most %', NEW.product_id, v_count,
            TG_TABLE_NAME, TG_ARGV[0]
            USING ERRCODE = 'check_violation', CONSTRAINT = TG_ARGV[1];
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER variants_per_product AFTER INSERT OR UPDATE OF product_id ON catalog.variants
    FOR EACH ROW EXECUTE FUNCTION catalog.limit_children_of_product(100,
        'product_has_too_many_variants');
CREATE TRIGGER images_per_product AFTER INSERT OR UPDATE OF product_id ON catalog.product_images
    FOR EACH ROW EXECUTE FUNCTION catalog.limit_children_of_product(20,
        'product_has_too_many_images');
CREATE TRIGGER attribute_values_per_product AFTER INSERT OR UPDATE OF product_id
    ON catalog.product_attribute_values
    FOR EACH ROW EXECUTE FUNCTION catalog.limit_children_of_product(50,
        'product_has_too_many_attribute_values');

-- ---- Bundles ----

-- What a bundle is made of: its leaf components with their total quantities, or, when the bundle
-- passes a bound of the expansion, one row that names the bound (exceeds: 'depth', 'links' or
-- 'quantity') and nothing else. The graph is walked level by level, the quantities of a component
-- added up at each, so that the cost grows with the links read and not with the paths through them,
-- which grow exponentially. It stops past p_max_depth levels or p_max_links links (a cycle reaches
-- either; a link counts once per level it is reached at). The one definition of "within bounds":
-- the read side lists what this returns, and the write side below refuses a bundle for which it
-- names a bound.
CREATE FUNCTION catalog.bundle_leaves(p_tenant bigint, p_bundle bigint,
    p_max_depth int DEFAULT 32, p_max_links bigint DEFAULT 1000,
    p_max_quantity numeric DEFAULT 1000000000000)
    RETURNS TABLE (product_id bigint, quantity numeric, exceeds text)
    LANGUAGE sql STABLE
    AS $$
    WITH RECURSIVE level(depth, ids, quantities, links) AS (
        SELECT 0, ARRAY[p.id], ARRAY[1::numeric], 0::bigint
        FROM catalog.products p
        WHERE p.tenant_id = p_tenant AND p.id = p_bundle
        UNION ALL
        SELECT l.depth + 1, n.ids, n.quantities, l.links + n.links
        FROM level l
        CROSS JOIN LATERAL (
            SELECT array_agg(g.id) AS ids, array_agg(g.quantity) AS quantities,
                   SUM(g.links)::bigint AS links
            FROM (
                SELECT e.id, SUM(e.quantity) AS quantity, count(*) AS links
                FROM (
                    SELECT r.from_product_id AS id, f.quantity * r.quantity AS quantity
                    FROM unnest(l.ids, l.quantities) AS f(id, quantity)
                    JOIN catalog.product_relations r ON r.tenant_id = p_tenant
                        AND r.relation = 'part_of_bundle' AND r.to_product_id = f.id
                    LIMIT p_max_links + 1
                ) AS e
                GROUP BY e.id
            ) AS g
        ) AS n
        WHERE n.ids IS NOT NULL AND l.depth <= p_max_depth AND l.links <= p_max_links
    ), leaf AS (
        SELECT u.id, SUM(u.quantity) AS quantity
        FROM level l
        CROSS JOIN LATERAL unnest(l.ids, l.quantities) AS u(id, quantity)
        WHERE l.depth > 0 AND NOT EXISTS (SELECT 1 FROM catalog.product_relations x
            WHERE x.tenant_id = p_tenant AND x.relation = 'part_of_bundle'
                AND x.to_product_id = u.id)
        GROUP BY u.id
    ), bound AS (
        SELECT CASE
            WHEN EXISTS (SELECT 1 FROM level l WHERE l.depth > p_max_depth) THEN 'depth'
            WHEN EXISTS (SELECT 1 FROM level l WHERE l.links > p_max_links) THEN 'links'
            WHEN EXISTS (SELECT 1 FROM leaf c WHERE c.quantity > p_max_quantity) THEN 'quantity'
        END AS exceeds
    )
    SELECT c.id, c.quantity, NULL::text FROM leaf c WHERE (SELECT exceeds FROM bound) IS NULL
    UNION ALL
    SELECT NULL, NULL, b.exceeds FROM bound b WHERE b.exceeds IS NOT NULL
$$;

-- The bundles that contain each of p_bundles, at any depth, themselves included: (origin, id) says
-- that id contains origin. Terminates on a cycle too.
CREATE FUNCTION catalog.bundles_above(p_tenant bigint, p_bundles bigint[])
    RETURNS TABLE (origin bigint, id bigint)
    LANGUAGE sql STABLE
    AS $$
    WITH RECURSIVE up(origin, id) AS (
        SELECT b, b FROM unnest(p_bundles) AS u(b) GROUP BY b
        UNION
        SELECT up.origin, r.to_product_id FROM up JOIN catalog.product_relations r
            ON r.tenant_id = p_tenant AND r.relation = 'part_of_bundle'
            AND r.from_product_id = up.id
    )
    SELECT origin, id FROM up
$$;

-- A relation 'A part_of_bundle B' keeps the graph of bundles one that a page can list: no cycle,
-- and every bundle that contains B (up to the ones that are part of nothing, whose expansions
-- contain everything below them) stays within the bounds of the read side. Every write of bundle
-- relations of a marketplace takes turns (one lock per tenant), and so sees the relations the
-- earlier ones committed: that is what makes two relations that are each fine but together close a
-- cycle, or together pass a bound, impossible. The check is per statement (a transition table), so
-- that a bundle of a thousand components is checked once, not a thousand times.
CREATE FUNCTION catalog.check_bundle_graph() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_tenant  bigint;
    v_bundles bigint[];
    v_from    bigint;
    v_to      bigint;
    v_exceeds text;
BEGIN
    FOR v_tenant IN SELECT DISTINCT e.tenant_id FROM new_edges e
        WHERE e.relation = 'part_of_bundle' ORDER BY 1
    LOOP
        PERFORM platform.lock_for_check('catalog.bundles', v_tenant);
        v_bundles := ARRAY(SELECT e.to_product_id FROM new_edges e
            WHERE e.tenant_id = v_tenant AND e.relation = 'part_of_bundle');
        -- NEW says that from is part of to. A cycle: to is, at any depth, part of from already.
        SELECT e.from_product_id, e.to_product_id INTO v_from, v_to
        FROM new_edges e
        JOIN catalog.bundles_above(v_tenant, v_bundles) a
            ON a.origin = e.to_product_id AND a.id = e.from_product_id
        WHERE e.tenant_id = v_tenant AND e.relation = 'part_of_bundle'
        LIMIT 1;
        IF FOUND THEN
            RAISE EXCEPTION 'product % is part of bundle % and cannot contain it', v_from, v_to
                USING ERRCODE = 'check_violation', CONSTRAINT = 'bundles_acyclic';
        END IF;
        -- The bundles the relations reach that are part of nothing: the expansion of each contains
        -- those of the bundles below it, so whichever bound they pass, these pass too.
        SELECT x.exceeds INTO v_exceeds
        FROM (SELECT DISTINCT a.id FROM catalog.bundles_above(v_tenant, v_bundles) a
            WHERE NOT EXISTS (SELECT 1 FROM catalog.product_relations r
                WHERE r.tenant_id = v_tenant AND r.relation = 'part_of_bundle'
                    AND r.from_product_id = a.id)) AS roots
        CROSS JOIN LATERAL catalog.bundle_leaves(v_tenant, roots.id) AS x
        WHERE x.exceeds IS NOT NULL
        LIMIT 1;
        IF v_exceeds IS NOT NULL THEN
            RAISE EXCEPTION 'a bundle would pass the bound on its %',
                CASE v_exceeds WHEN 'depth' THEN 'depth' WHEN 'links' THEN 'number of components'
                    ELSE 'quantity of a component' END
                USING ERRCODE = 'check_violation',
                    CONSTRAINT = CASE v_exceeds WHEN 'depth' THEN 'bundles_too_deep'
                        WHEN 'links' THEN 'bundles_too_wide' ELSE 'bundles_quantity_too_large' END;
        END IF;
    END LOOP;
    RETURN NULL;
END
$$;
CREATE TRIGGER bundles_within_bounds_on_insert AFTER INSERT ON catalog.product_relations
    REFERENCING NEW TABLE AS new_edges
    FOR EACH STATEMENT EXECUTE FUNCTION catalog.check_bundle_graph();
CREATE TRIGGER bundles_within_bounds_on_update AFTER UPDATE ON catalog.product_relations
    REFERENCING NEW TABLE AS new_edges
    FOR EACH STATEMENT EXECUTE FUNCTION catalog.check_bundle_graph();

-- ---- Exact decimals ----

-- A decimal attribute is stored as written or refused, never rounded: numeric(18,4) rounded
-- silently what had more digits after the point. The bounds are the same.
ALTER TABLE catalog.product_attribute_values ALTER COLUMN dec_value TYPE numeric;
ALTER TABLE catalog.product_attribute_values ADD CONSTRAINT product_attribute_values_decimal_range
    CHECK (scale(dec_value) <= 4 AND abs(dec_value) < 100000000000000);
