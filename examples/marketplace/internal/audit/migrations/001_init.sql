-- audit: an append-only log of who did what to which entity. It is an event LOG for people
-- (support, moderation, compliance), not event sourcing: no module rebuilds its state from it. Rows
-- are never updated or deleted: the application and operator roles are granted INSERT and SELECT
-- only (the default privileges below), so they hold no UPDATE, DELETE or TRUNCATE privilege. The
-- owner role, which runs the migrations, still could; nothing here stops it (ARCHITECTURE.md,
-- "What the database guarantees").

CREATE SCHEMA audit;
GRANT USAGE ON SCHEMA audit TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA audit GRANT SELECT, INSERT ON TABLES TO marketplace_app,
    marketplace_operator;

CREATE TABLE audit.entries (
    tenant_id     bigint      NOT NULL,
    id            bigint      GENERATED ALWAYS AS IDENTITY,
    at            timestamptz NOT NULL DEFAULT now(),
    actor_user_id bigint,
    action        text        NOT NULL CHECK (action ~ '^[a-z_]+(\.[a-z_]+)+$'),
    subject_type  text        NOT NULL CHECK (subject_type ~ '^[a-z_]+$'),
    subject_id    bigint      NOT NULL,
    details       jsonb       NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(details) = 'object'),
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id) REFERENCES tenants.tenants (id),
    FOREIGN KEY (tenant_id, actor_user_id) REFERENCES tenants.users (tenant_id, id)
);
CREATE INDEX entries_by_actor ON audit.entries (tenant_id, actor_user_id)
    WHERE actor_user_id IS NOT NULL;
CREATE INDEX entries_by_subject ON audit.entries (tenant_id, subject_type, subject_id, id DESC);

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE audit.entries ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON audit.entries
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
