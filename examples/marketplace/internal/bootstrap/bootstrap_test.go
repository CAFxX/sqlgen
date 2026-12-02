package bootstrap_test

import (
	"os"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

const moduleSchemas = `ARRAY['tenants', 'catalog', 'sellers', 'audit']`

// The tenancy rules of ARCHITECTURE.md as a check over the whole schema, so that a table a later module adds
// cannot forget them: every tenant-owned table has tenant_id, first in its primary key, first in every foreign key
// (or the foreign key points at tenants.tenants), and row-level security forced with a policy.
func TestEveryTenantTableFollowsTheTenancyRules(t *testing.T) {
	d := testpg.Get(t)
	op := d.Open(t, platform.RoleOperator, false)

	query := func(name, q string) {
		t.Helper()
		rows, err := op.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var what string
			rows.Scan(&what)
			t.Errorf("%s: %s", name, what)
		}
	}

	query("a table without tenant_id", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+`) AND c.oid <> 'tenants.tenants'::regclass
		  AND NOT EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id' AND NOT a.attisdropped AND a.attnotnull)`)

	query("a primary key that does not start with tenant_id", `
		SELECT c.conrelid::regclass::text FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
		WHERE c.contype = 'p' AND n.nspname = ANY(`+moduleSchemas+`) AND c.conrelid <> 'tenants.tenants'::regclass
		  AND (SELECT attname FROM pg_attribute WHERE attrelid = c.conrelid AND attnum = c.conkey[1]) <> 'tenant_id'`)

	query("a foreign key that does not start with tenant_id", `
		SELECT c.conname FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
		WHERE c.contype = 'f' AND n.nspname = ANY(`+moduleSchemas+`)
		  AND (SELECT attname FROM pg_attribute WHERE attrelid = c.conrelid AND attnum = c.conkey[1]) <> 'tenant_id'`)

	query("a foreign key onto another table that does not start with tenant_id", `
		SELECT c.conname FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
		WHERE c.contype = 'f' AND n.nspname = ANY(`+moduleSchemas+`) AND c.confrelid <> 'tenants.tenants'::regclass
		  AND (SELECT attname FROM pg_attribute WHERE attrelid = c.confrelid AND attnum = c.confkey[1]) <> 'tenant_id'`)

	query("a table without forced row-level security and a policy", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+`)
		  AND NOT (c.relrowsecurity AND c.relforcerowsecurity AND EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid))`)

	query("a module table the application role owns or may alter", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+`)
		  AND (pg_get_userbyid(c.relowner) = '`+platform.RoleApp+`' OR has_table_privilege('`+platform.RoleApp+`', c.oid, 'TRUNCATE') OR has_table_privilege('`+platform.RoleApp+`', c.oid, 'REFERENCES'))`)

	query("a role with more power than the application needs", `
		SELECT rolname FROM pg_roles WHERE rolname IN ('`+platform.RoleApp+`', '`+platform.RoleOwner+`') AND (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)`)

	// The audit log is append-only for everyone the application connects as.
	var update, del bool
	if err := op.QueryRow(`SELECT has_table_privilege('`+platform.RoleApp+`', 'audit.entries', 'UPDATE'), has_table_privilege('`+platform.RoleApp+`', 'audit.entries', 'DELETE')`).Scan(&update, &del); err != nil {
		t.Fatal(err)
	}
	if update || del {
		t.Errorf("the application role may change audit entries (update %v, delete %v)", update, del)
	}
}
