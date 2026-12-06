package bootstrap_test

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

const moduleSchemas = `ARRAY['tenants', 'catalog', 'sellers', 'audit']`

// tenantSetting is the tenant the transaction runs for, as PostgreSQL prints the expression of the
// policies (platform/migrations/001_tenant_context.sql).
const tenantSetting = `(NULLIF(current_setting('app.tenant_id'::text, true), ''::text))::bigint`

// The tenancy rules of ARCHITECTURE.md as a check over the whole schema, so that a table a later
// module adds cannot forget them: every tenant-owned table has tenant_id, first in its primary key,
// first in every foreign key (or the foreign key points at tenants.tenants), and row-level security
// forced with a policy.
func TestEveryTenantTableFollowsTheTenancyRules(t *testing.T) {
	t.Parallel()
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
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+
		`) AND c.oid <> 'tenants.tenants'::regclass
		  AND NOT EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid
		  AND a.attname = 'tenant_id' AND NOT a.attisdropped AND a.attnotnull)`)

	query("a primary key that does not start with tenant_id", `
		SELECT c.conrelid::regclass::text FROM pg_constraint c JOIN pg_namespace n
		ON n.oid = c.connamespace
		WHERE c.contype = 'p' AND n.nspname = ANY(`+moduleSchemas+
		`) AND c.conrelid <> 'tenants.tenants'::regclass
		  AND (SELECT attname FROM pg_attribute WHERE attrelid = c.conrelid
		  AND attnum = c.conkey[1]) <> 'tenant_id'`)

	query("a foreign key that does not start with tenant_id", `
		SELECT c.conname FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
		WHERE c.contype = 'f' AND n.nspname = ANY(`+moduleSchemas+`)
		  AND (SELECT attname FROM pg_attribute WHERE attrelid = c.conrelid
		  AND attnum = c.conkey[1]) <> 'tenant_id'`)

	query("a foreign key onto another table that does not start with tenant_id", `
		SELECT c.conname FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
		WHERE c.contype = 'f' AND n.nspname = ANY(`+moduleSchemas+
		`) AND c.confrelid <> 'tenants.tenants'::regclass
		  AND (SELECT attname FROM pg_attribute WHERE attrelid = c.confrelid
		  AND attnum = c.confkey[1]) <> 'tenant_id'`)

	query("a table without forced row-level security", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+
		`) AND NOT (c.relrowsecurity AND c.relforcerowsecurity)`)

	// One policy per table, for every command; without a WITH CHECK of its own the USING expression
	// checks the rows written too.
	quoted := strings.ReplaceAll(tenantSetting, "'", "''") // inside the string literals below
	query("a tenant table whose policy is not the tenant check for every command", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+
		`) AND c.oid <> 'tenants.tenants'::regclass
		  AND NOT EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid AND p.polcmd = '*'
		  AND p.polpermissive AND p.polwithcheck IS NULL
		      AND pg_get_expr(p.polqual, p.polrelid) = '(tenant_id = `+quoted+`)')`)

	query("a tenants.tenants policy that is not read-only on the own row, or a write privilege "+
		"of the application role", `
		SELECT 'policy' FROM pg_policy p WHERE p.polrelid = 'tenants.tenants'::regclass
		AND (p.polcmd <> 'r' OR pg_get_expr(p.polqual,
		p.polrelid) <> '(id = `+quoted+`)')
		UNION ALL SELECT 'privilege' WHERE has_table_privilege('`+platform.RoleApp+
		`', 'tenants.tenants', 'INSERT') OR has_table_privilege('`+platform.RoleApp+
		`', 'tenants.tenants', 'UPDATE') OR has_table_privilege('`+platform.RoleApp+
		`', 'tenants.tenants', 'DELETE')`)

	query("a module table the application role owns or may alter", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+`)
		  AND (pg_get_userbyid(c.relowner) = '`+platform.RoleApp+`' OR has_table_privilege('`+
		platform.RoleApp+`', c.oid, 'TRUNCATE') OR has_table_privilege('`+platform.RoleApp+
		`', c.oid, 'REFERENCES'))`)

	query("a role with more power than the application needs", `
		SELECT rolname FROM pg_roles WHERE rolname IN ('`+platform.RoleApp+`', '`+
		platform.RoleOwner+`') AND (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)`)

	// What no constraint can state, privileges do. The audit log is append-only for the roles the
	// application and the control plane connect as, and no application role may move an attribute
	// definition to another category. (The owner, which runs the migrations, can do both: see
	// ARCHITECTURE.md, "What the database guarantees".)
	query("a privilege that would let an application role rewrite the audit log or move a "+
		"definition", `
		SELECT r || ' ' || what FROM unnest(ARRAY['`+platform.RoleApp+`', '`+platform.RoleOperator+
		`']) AS r, unnest(ARRAY['audit UPDATE', 'audit DELETE', 'audit TRUNCATE',
		'definition category UPDATE']) AS what
		WHERE CASE what
		  WHEN 'audit UPDATE' THEN has_table_privilege(r, 'audit.entries', 'UPDATE')
		  WHEN 'audit DELETE' THEN has_table_privilege(r, 'audit.entries', 'DELETE')
		  WHEN 'audit TRUNCATE' THEN has_table_privilege(r, 'audit.entries', 'TRUNCATE')
		  ELSE has_column_privilege(r, 'catalog.attribute_definitions', 'category_id', 'UPDATE')
		END`)
}

// Row-level security behaves on every tenant table, not only in shape: with no tenant context the
// application role sees nothing, with one it sees exactly that tenant's rows (counted by the
// control plane).
func TestRowLevelSecurityOnEveryTenantTable(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tenants := d.Seeded(t)
	op, app := d.Open(t, platform.RoleOperator, false), d.Open(t, platform.RoleApp, false)

	rows, err := op.Query(
		`SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(` + moduleSchemas +
			`) AND c.oid <> 'tenants.tenants'::regclass ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	rows.Close()
	if len(tables) < 20 {
		t.Fatalf("only %d tenant tables found", len(tables))
	}

	count := func(db *sql.DB, table string, tenant platform.TenantID) (n int) {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if tenant != 0 {
			if _, err := tx.Exec("SELECT set_config('app.tenant_id', $1, true)",
				fmt.Sprint(int64(tenant))); err != nil {
				t.Fatal(err)
			}
		}
		q := "SELECT count(*) FROM " + table
		if db == op {
			q += fmt.Sprintf(" WHERE tenant_id = %d", int64(tenant))
		}
		if err := tx.QueryRow(q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	bitten := 0
	for _, table := range tables {
		if n := count(app, table, 0); n != 0 {
			t.Errorf("%s: %d rows visible without a tenant context", table, n)
		}
		for _, tn := range tenants {
			want := count(op, table, tn.ID)
			if got := count(app, table, tn.ID); got != want {
				t.Errorf("%s: tenant %d sees %d rows, owns %d", table, tn.ID, got, want)
			}
			if want > 0 {
				bitten++
			}
		}
	}
	if bitten < len(tables) { // a few tables are empty in the seed; most must not be
		t.Errorf("only %d of %d (table, tenant) pairs have rows: the seed does not exercise the "+
			"check", bitten, len(tables)*len(tenants))
	}
}
