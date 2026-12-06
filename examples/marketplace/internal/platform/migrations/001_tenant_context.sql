-- Tenant context and row-level security helpers shared by every module.
--
-- The application sets `app.tenant_id` with set_config(..., is_local => true) inside every
-- transaction it runs (see platform.DB.Read / Write); a policy that reads it denies everything when
-- it is not set.

CREATE FUNCTION platform.current_tenant_id() RETURNS bigint
    LANGUAGE sql STABLE PARALLEL SAFE
    AS $$ SELECT nullif(current_setting('app.tenant_id', true), '')::bigint $$;

-- Every tenant-owned table calls this once: RLS on, forced for the table owner too, one policy that
-- both filters reads and checks writes. The tenant_id column is part of every such table by rule.
--
-- The planner is also told to know nothing of that column. What it learns from a sample is how
-- many rows the tenants it saw have, and a tenant it has not seen (one that was set up after the
-- last ANALYZE, or in a database never analyzed) is then guessed at a single row, whatever its
-- size: the plans chosen for it join and loop as if every table were empty. Without statistics the
-- planner assumes a fixed share of the table for any one tenant, which is the same guess whether
-- or not the marketplace was ever analyzed, and a sound one for a table that holds many.
CREATE FUNCTION platform.enable_tenant_rls(tbl regclass) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    EXECUTE format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY', tbl);
    EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', tbl);
    EXECUTE format('ALTER TABLE %s ALTER COLUMN tenant_id SET STATISTICS 0', tbl);
    EXECUTE format(
        'CREATE POLICY tenant_isolation ON %s USING (tenant_id = platform.current_tenant_id()) '
        'WITH CHECK (tenant_id = platform.current_tenant_id())',
        tbl);
END
$$;

GRANT USAGE ON SCHEMA platform TO marketplace_app, marketplace_operator;
-- The ledger of applied migrations is the owner's business only.
