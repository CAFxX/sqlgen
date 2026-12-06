-- tenants: marketplaces (tenants), the party model (people and organizations), users, roles,
-- memberships and per-tenant settings. Every table except tenants.tenants carries tenant_id as the
-- first column of its primary key and of every foreign key, so a row can never point at another
-- marketplace's row.

CREATE SCHEMA tenants;
GRANT USAGE ON SCHEMA tenants TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenants GRANT SELECT, INSERT, UPDATE, DELETE
    ON TABLES TO marketplace_app, marketplace_operator;

-- A tenant is a marketplace operator. One currency per marketplace: every amount in it is integer
-- minor units.
CREATE TABLE tenants.tenants (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    slug       text        NOT NULL UNIQUE CHECK (slug ~ '^[a-z0-9][a-z0-9-]{1,62}$'),
    name       text        NOT NULL CHECK (name <> ''),
    currency   text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status     text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    created_at timestamptz NOT NULL DEFAULT now()
);
-- A tenant sees its own row and nothing else. It has no write privilege and no write policy: only
-- the control plane (marketplace_operator, which bypasses row-level security) provisions tenants.
ALTER TABLE tenants.tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants.tenants FORCE ROW LEVEL SECURITY;
CREATE POLICY own_row ON tenants.tenants FOR SELECT
    USING (id = nullif(current_setting('app.tenant_id', true), '')::bigint);
-- Reads only: the application role cannot create, change or delete a tenant even under its own
-- context.
REVOKE INSERT, UPDATE, DELETE ON tenants.tenants FROM marketplace_app;

-- Party model: a party is a person or an organization. Buyers and sellers are parties; B2C is the
-- primary journey (a person buys from a person or an organization), C2C and B2B are the same tables
-- with other kinds.
CREATE TABLE tenants.parties (
    tenant_id    bigint      NOT NULL REFERENCES tenants.tenants (id),
    id           bigint      GENERATED ALWAYS AS IDENTITY,
    kind         text        NOT NULL CHECK (kind IN ('person', 'organization')),
    display_name text        NOT NULL CHECK (display_name <> ''),
    -- The caller's own identifier of the party (an import key): unique per tenant, so registering
    -- the same party twice is refused by the database.
    external_ref text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, id, kind),
    UNIQUE (tenant_id, external_ref)
);

-- Class-table inheritance with a discriminator: the subtype row repeats the kind as a constant and
-- the composite foreign key proves it matches the party, so a person row can never hang off an
-- organization.
CREATE TABLE tenants.people (
    tenant_id   bigint NOT NULL,
    party_id    bigint NOT NULL,
    kind        text   NOT NULL DEFAULT 'person' CHECK (kind = 'person'),
    given_name  text   NOT NULL CHECK (given_name <> ''),
    family_name text   NOT NULL CHECK (family_name <> ''),
    PRIMARY KEY (tenant_id, party_id),
    FOREIGN KEY (tenant_id, party_id, kind) REFERENCES tenants.parties (tenant_id, id, kind)
);

CREATE TABLE tenants.organizations (
    tenant_id  bigint NOT NULL,
    party_id   bigint NOT NULL,
    kind       text   NOT NULL DEFAULT 'organization' CHECK (kind = 'organization'),
    legal_name text   NOT NULL CHECK (legal_name <> ''),
    tax_id     text,
    PRIMARY KEY (tenant_id, party_id),
    FOREIGN KEY (tenant_id, party_id, kind) REFERENCES tenants.parties (tenant_id, id, kind)
);

-- A user is a login of a person. Authentication itself is out of scope.
CREATE TABLE tenants.users (
    tenant_id  bigint      NOT NULL REFERENCES tenants.tenants (id),
    id         bigint      GENERATED ALWAYS AS IDENTITY,
    person_id  bigint      NOT NULL,
    email      text        NOT NULL CHECK (email = lower(email) AND email ~ '^[^@\s]+@[^@\s]+$'),
    status     text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, email),
    UNIQUE (tenant_id, person_id),
    FOREIGN KEY (tenant_id, person_id) REFERENCES tenants.people (tenant_id, party_id)
);

CREATE TABLE tenants.roles (
    tenant_id bigint NOT NULL REFERENCES tenants.tenants (id),
    id        bigint GENERATED ALWAYS AS IDENTITY,
    key       text   NOT NULL CHECK (key ~ '^[a-z][a-z_]*$'),
    name      text   NOT NULL CHECK (name <> ''),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, key)
);

CREATE TABLE tenants.role_permissions (
    tenant_id  bigint NOT NULL,
    role_id    bigint NOT NULL,
    permission text   NOT NULL CHECK (permission ~ '^[a-z_]+(\.[a-z_]+)+$'),
    PRIMARY KEY (tenant_id, role_id, permission),
    FOREIGN KEY (tenant_id, role_id) REFERENCES tenants.roles (tenant_id, id)
);

-- A user acts for an organization with a role.
CREATE TABLE tenants.memberships (
    tenant_id       bigint      NOT NULL,
    organization_id bigint      NOT NULL,
    user_id         bigint      NOT NULL,
    role_id         bigint      NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, organization_id, user_id),
    FOREIGN KEY (tenant_id, organization_id) REFERENCES tenants.organizations (tenant_id, party_id),
    FOREIGN KEY (tenant_id, user_id) REFERENCES tenants.users (tenant_id, id),
    FOREIGN KEY (tenant_id, role_id) REFERENCES tenants.roles (tenant_id, id)
);
CREATE INDEX memberships_by_user ON tenants.memberships (tenant_id, user_id);
CREATE INDEX memberships_by_role ON tenants.memberships (tenant_id, role_id);

-- Flexible per-tenant configuration: the one place a JSONB document is the right shape.
CREATE TABLE tenants.settings (
    tenant_id  bigint      NOT NULL REFERENCES tenants.tenants (id),
    key        text        NOT NULL CHECK (key ~ '^[a-z_]+(\.[a-z_]+)*$'),
    value      jsonb       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, key)
);

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE tenants.parties ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.parties
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.people ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.people
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.organizations ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.organizations
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.users ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.users
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.roles ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.roles
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.role_permissions ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.role_permissions
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.memberships ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.memberships
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE tenants.settings ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON tenants.settings
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
