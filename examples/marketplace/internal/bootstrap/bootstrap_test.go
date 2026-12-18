package bootstrap_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/bootstrap"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

const moduleSchemas = `ARRAY['tenants', 'catalog', 'sellers', 'audit', 'pricing', 'inventory',
	'orders', 'payments', 'fulfillment', 'ledger']`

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

	// Exactly one policy per table, for every command and every role (PUBLIC: polroles = {0}); a
	// second one, even a restrictive one, is a rule this check does not know. Without a WITH CHECK
	// of its own the USING expression checks the rows written too.
	quoted := strings.ReplaceAll(tenantSetting, "'", "''") // inside the string literals below
	query("a tenant table whose only policy is not the tenant check for every command and role", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+
		`) AND c.oid <> 'tenants.tenants'::regclass
		  AND ((SELECT count(*) FROM pg_policy p WHERE p.polrelid = c.oid) <> 1
		  OR NOT EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid AND p.polcmd = '*'
		  AND p.polroles = '{0}' AND p.polpermissive AND p.polwithcheck IS NULL
		      AND pg_get_expr(p.polqual, p.polrelid) = '(tenant_id = `+quoted+`)'))`)

	query("a tenants.tenants policy that is not read-only on the own row, or a write privilege "+
		"of the application role", `
		SELECT 'policy' FROM pg_policy p WHERE p.polrelid = 'tenants.tenants'::regclass
		AND (p.polcmd <> 'r' OR pg_get_expr(p.polqual,
		p.polrelid) <> '(id = `+quoted+`)')
		UNION ALL SELECT 'privilege' WHERE has_any_column_privilege('`+platform.RoleApp+
		`', 'tenants.tenants', 'INSERT') OR has_any_column_privilege('`+platform.RoleApp+
		`', 'tenants.tenants', 'UPDATE') OR has_table_privilege('`+platform.RoleApp+
		`', 'tenants.tenants', 'DELETE')`)

	query("a module table the application role owns or may alter", `
		SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind = 'r' AND n.nspname = ANY(`+moduleSchemas+`)
		  AND (pg_get_userbyid(c.relowner) = '`+platform.RoleApp+`' OR has_table_privilege('`+
		platform.RoleApp+`', c.oid, 'TRUNCATE') OR has_any_column_privilege('`+platform.RoleApp+
		`', c.oid, 'REFERENCES'))`)

	query("a role with more power than the application needs", `
		SELECT rolname FROM pg_roles WHERE rolname IN ('`+platform.RoleApp+`', '`+
		platform.RoleOwner+`') AND (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)`)

	// What no constraint can state, privileges do. The audit log is append-only for the roles the
	// application and the control plane connect as (no UPDATE of any column, whole-table or one
	// column's), and no application role may move an attribute definition to another category. (The
	// owner, which runs the migrations, can do both: see ARCHITECTURE.md, "What the database
	// guarantees".)
	query("a privilege that would let an application role rewrite the audit log or move a "+
		"definition", `
		SELECT r || ' ' || what FROM unnest(ARRAY['`+platform.RoleApp+`', '`+platform.RoleOperator+
		`']) AS r, unnest(ARRAY['audit UPDATE', 'audit DELETE', 'audit TRUNCATE',
		'definition category UPDATE']) AS what
		WHERE CASE what
		  WHEN 'audit UPDATE' THEN has_any_column_privilege(r, 'audit.entries', 'UPDATE')
		  WHEN 'audit DELETE' THEN has_table_privilege(r, 'audit.entries', 'DELETE')
		  WHEN 'audit TRUNCATE' THEN has_table_privilege(r, 'audit.entries', 'TRUNCATE')
		  ELSE has_column_privilege(r, 'catalog.attribute_definitions', 'category_id', 'UPDATE')
		END`)

	// Every privilege of the roles of the application on every module table, pinned: a table's
	// write privileges are part of what it guarantees (a record that is never rewritten, a counter
	// that is never removed), and a migration that changes them changes this list. UPDATE(…) is an
	// UPDATE of some columns only.
	restricted := map[string]string{
		"audit.entries":                 "SELECT,INSERT",
		"catalog.attribute_definitions": "SELECT,INSERT,UPDATE(…),DELETE",
		"catalog.product_sizes":         "SELECT,INSERT,UPDATE",
		"inventory.stock_items":         "SELECT,INSERT,UPDATE",
		"inventory.stock_movements":     "SELECT,INSERT",
		"inventory.reservations":        "SELECT,INSERT,UPDATE(…)",
		"orders.carts":                  "SELECT,INSERT,UPDATE(…)",
		"orders.cart_items":             "SELECT,INSERT,UPDATE(…),DELETE",
		"orders.orders":                 "SELECT,INSERT,UPDATE(…)",
		"orders.suborders":              "SELECT,INSERT",
		"orders.order_lines":            "SELECT,INSERT",
		"orders.order_events":           "SELECT,INSERT",
		"pricing.listing_prices":        "SELECT,INSERT,UPDATE(…)",
		"pricing.coupon_parties":        "SELECT,INSERT,UPDATE",
		"pricing.coupons":               "SELECT,INSERT,UPDATE",
		"pricing.promotion_counts":      "SELECT,INSERT,UPDATE",
		"pricing.promotions":            "SELECT,INSERT,UPDATE",
		"pricing.redemptions":           "SELECT,INSERT,UPDATE(…)",
		"payments.intents":              "SELECT,INSERT,UPDATE(…)",
		"payments.events":               "SELECT,INSERT",
		"payments.inbox":                "SELECT,INSERT,UPDATE(…)",
		"payments.refunds":              "SELECT,INSERT,UPDATE(…)",
		"fulfillment.shipments":         "SELECT,INSERT,UPDATE(…)",
		"fulfillment.returns":           "SELECT,INSERT,UPDATE(…)",
		"fulfillment.return_lines":      "SELECT,INSERT,UPDATE(…)",
		"ledger.payouts":                "SELECT,INSERT,UPDATE(…)",
		"ledger.journals":               "SELECT,INSERT",
		"ledger.postings":               "SELECT,INSERT",
		"ledger.terms":                  "SELECT,INSERT",
	}
	// where the application role may do less than the control plane: it provisions
	application := map[string]string{"ledger.terms": "SELECT"}
	rows, err := op.Query(`SELECT c.oid::regclass::text, r, concat_ws(',',
		  CASE WHEN has_table_privilege(r, c.oid, 'SELECT') THEN 'SELECT' END,
		  CASE WHEN has_table_privilege(r, c.oid, 'INSERT') THEN 'INSERT' END,
		  CASE WHEN has_table_privilege(r, c.oid, 'UPDATE') THEN 'UPDATE'
		       WHEN has_any_column_privilege(r, c.oid, 'UPDATE') THEN 'UPDATE(…)' END,
		  CASE WHEN has_table_privilege(r, c.oid, 'DELETE') THEN 'DELETE' END,
		  CASE WHEN has_table_privilege(r, c.oid, 'TRUNCATE') THEN 'TRUNCATE' END,
		  CASE WHEN has_any_column_privilege(r, c.oid, 'REFERENCES') THEN 'REFERENCES' END,
		  CASE WHEN has_table_privilege(r, c.oid, 'TRIGGER') THEN 'TRIGGER' END,
		  CASE WHEN has_table_privilege(r, c.oid, 'MAINTAIN') THEN 'MAINTAIN' END)
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace,
		unnest(ARRAY['` + platform.RoleApp + `', '` + platform.RoleOperator + `']) AS r
		WHERE c.relkind = 'r' AND n.nspname = ANY(` + moduleSchemas + `)
		  AND c.oid <> 'tenants.tenants'::regclass`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var table, role, privileges string
		if err := rows.Scan(&table, &role, &privileges); err != nil {
			t.Fatal(err)
		}
		want, ok := restricted[table]
		if !ok {
			want = "SELECT,INSERT,UPDATE,DELETE"
		}
		if less, ok := application[table]; ok && role == platform.RoleApp {
			want = less
		}
		if privileges != want {
			t.Errorf("%s on %s: %s, want %s", role, table, privileges, want)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	// The same privilege is a list of columns, so the other way round it is a trap: a column added
	// to the table later is updatable by nobody until its migration grants it.
	query("a column of the attribute definitions that an application role cannot update", `
		SELECT r || ' ' || a.attname
		FROM unnest(ARRAY['`+platform.RoleApp+`', '`+platform.RoleOperator+`']) AS r,
		pg_attribute a WHERE a.attrelid = 'catalog.attribute_definitions'::regclass
		AND a.attnum > 0 AND NOT a.attisdropped
		AND a.attname NOT IN ('tenant_id', 'id', 'category_id')
		AND NOT has_column_privilege(r, a.attrelid, a.attnum, 'UPDATE')`)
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

// storedCode lists what the database holds as code, however a migration spelled it (a CREATE, an
// anonymous block that executes one, an extension that ships them): user functions, procedures and
// aggregates, triggers, event triggers, rules (other than a view's own), operators, casts,
// languages and extensions. Objects of the server itself have an oid below 16384. A view is not
// code: it is a stored query, declarative like a policy.
const storedCode = `
	SELECT 'function ' || p.oid::regprocedure::text FROM pg_proc p WHERE p.oid >= 16384
	UNION ALL SELECT 'trigger ' || tgname || ' on ' || tgrelid::regclass::text FROM pg_trigger
		WHERE NOT tgisinternal
	UNION ALL SELECT 'event trigger ' || evtname FROM pg_event_trigger
	UNION ALL SELECT 'rule ' || r.rulename FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class
		WHERE c.relnamespace NOT IN ('pg_catalog'::regnamespace, 'information_schema'::regnamespace)
		AND (c.relkind NOT IN ('v', 'm') OR r.rulename <> '_RETURN')
	UNION ALL SELECT 'operator ' || oprname FROM pg_operator WHERE oid >= 16384
	UNION ALL SELECT 'cast ' || castsource::regtype::text || ' as ' || casttarget::regtype::text
		FROM pg_cast WHERE oid >= 16384
	UNION ALL SELECT 'language ' || lanname FROM pg_language WHERE oid >= 16384
	UNION ALL SELECT 'extension ' || extname FROM pg_extension WHERE extname <> 'plpgsql'`

type querier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// found runs storedCode and returns what it listed.
func found(t *testing.T, q querier) []string {
	t.Helper()
	return column(t, q, storedCode)
}

// column returns the rows of a query of one column of text.
func column(t *testing.T, q querier, query string) (what []string) {
	t.Helper()
	rows, err := q.QueryContext(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		what = append(what, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return what
}

// dbosCode is the stored code DBOS installs in its schema, third-party infrastructure the owner
// accepted: its SQL client functions and the trigger that tells a waiting workflow of a message.
var dbosCode = []string{
	"function dbos.enqueue_workflow(text,text,json[],json,text,text,text,text,bigint,bigint,text," +
		"integer,text,text,text,bigint,text)",
	"function dbos.notifications_function()",
	"function dbos.send_message(text,json,text,text)",
	"trigger dbos_notifications_trigger on dbos.notifications",
}

// ours is what storedCode lists besides exactly what DBOS installs.
func ours(t *testing.T, listed []string) []string {
	t.Helper()
	for _, d := range dbosCode {
		i := slices.Index(listed, d)
		if i < 0 {
			t.Errorf("DBOS's %s is not listed", d)
			continue
		}
		listed = slices.Delete(listed, i, i+1)
	}
	return listed
}

// Deploying again over a deployed database costs the same few round trips however many roles and
// migrations there are, on new connections as a deploy job opens them (nothing is prepared first):
// the roles are right (one query), and every migration is applied unedited (the lock with the
// ledger's DDL, one query, the unlock). DBOS's own migration is not counted.
func TestDeployingAgainCostsAFewRoundTrips(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ctx := context.Background()
	admin, turns := testpg.DeployCounting(t, d.SuperuserDSN())
	if err := bootstrap.ProvisionRoles(ctx, admin, testpg.Passwords); err != nil {
		t.Fatal(err)
	}
	if n := trips(turns); n != 1 {
		t.Errorf("provisioning the roles again: %d round trips, want 1", n)
	}
	owner, turns := testpg.DeployCounting(t, d.DSN(platform.RoleOwner))
	if err := migrate.Apply(ctx, owner, bootstrap.Migrations()...); err != nil {
		t.Fatal(err)
	}
	if n := trips(turns); n != 3 {
		t.Errorf("migrating again: %d round trips, want 3", n)
	}
}

// Provisioning creates the roles that are missing as asked (login, no superuser, row-level security
// bypassed by the one that asks it), and leaves an existing role and its password alone. The
// database quotes the names and the passwords: a quote, a backslash or a semicolon in them is
// data, and an empty password is refused. Creating costs five round trips (ask, lock, ask again,
// create, unlock), finding every role there one.
func TestProvisioningCreatesTheMissingRoles(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ctx := context.Background()
	super := d.OpenSuperuser(t)
	names := scratchRoles(t, super, "kept", "plain", `odd "Name"; --`, "counted")
	kept, plain, odd, counted := names[0], names[1], names[2], names[3]
	createRole(t, super, kept, "kept password", "")
	if err := bootstrap.Provision(ctx, super, []bootstrap.Role{
		bootstrap.NewRole(kept, "new password", false),
		bootstrap.NewRole(plain, `it's a \ password`, false),
		bootstrap.NewRole(odd, "pw';--", true)}); err != nil {
		t.Fatal(err)
	}
	got := column(t, super, fmt.Sprintf(`SELECT format('%%s %%s %%s %%s', rolname, rolcanlogin,
		rolsuper, rolbypassrls) FROM pg_roles WHERE rolname IN (%s) ORDER BY rolname`,
		quoted(kept, plain, odd)))
	want := []string{kept + " t f f", odd + " t f t", plain + " t f f"}
	if !slices.Equal(got, want) {
		t.Fatalf("roles:\n%q\nwant:\n%q", got, want)
	}
	for _, c := range []struct {
		role, password string
		in             bool
	}{{kept, "kept password", true}, {kept, "new password", false},
		{plain, `it's a \ password`, true}, {odd, "pw';--", true}} {
		if err := login(ctx, d, c.role, c.password); (err == nil) != c.in {
			t.Errorf("%s with password %q: %v", c.role, c.password, err)
		}
	}
	for _, pw := range []bootstrap.Passwords{{App: "a", Operator: "o"}, {Owner: "o", Operator: "o"},
		{Owner: "o", App: "a"}} {
		if err := bootstrap.ProvisionRoles(ctx, super, pw); err == nil {
			t.Errorf("provisioned with an empty password: %+v", pw)
		}
	}
	admin, turns := testpg.DeployCounting(t, d.SuperuserDSN())
	for i, want := range []int64{5, 6} { // created, then found
		if err := bootstrap.Provision(ctx, admin, []bootstrap.Role{bootstrap.NewRole(counted, "pw",
			false)}); err != nil {
			t.Fatal(err)
		}
		if n := trips(turns); n != want {
			t.Errorf("provisioning %d: %d round trips in all, want %d", i+1, n, want)
		}
	}
}

// The attributes provisioning checks, in the order it reports them. The design needs each unset
// but LOGIN, and BYPASSRLS for the control plane only.
var roleAttributes = []string{"LOGIN", "SUPERUSER", "CREATEROLE", "CREATEDB", "REPLICATION",
	"BYPASSRLS"}

// attributeWord is how PostgreSQL spells the attribute set or not.
func attributeWord(attribute string, set bool) string {
	if set {
		return attribute
	}
	return "NO" + attribute
}

// refusal is the error of a role that has the attribute set, or not, where the design needs the
// opposite.
func refusal(role, attribute string, has bool) bootstrap.RoleAttributeError {
	return bootstrap.RoleAttributeError{Role: role, Have: attributeWord(attribute, has),
		Want: attributeWord(attribute, !has)}
}

// refusals is the attributes err refuses, in order: nil for no error, and a failure for any error
// that is not made of them.
func refusals(t *testing.T, err error) []bootstrap.RoleAttributeError {
	t.Helper()
	if err == nil {
		return nil
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("not an error of attributes: %v", err)
	}
	var out []bootstrap.RoleAttributeError
	for _, e := range joined.Unwrap() {
		var attr *bootstrap.RoleAttributeError
		if !errors.As(e, &attr) {
			t.Fatalf("not an error of an attribute: %v", e)
		}
		out = append(out, *attr)
	}
	return out
}

// An existing role is accepted exactly when each attribute is what the design needs, whatever its
// password: every combination of attributes that differ, for a role that must bypass row-level
// security and for one that must not, fails with an error for each, in order, naming the role and
// the attribute as it is and as it should be. A failure creates nothing (a missing role next to
// the bad ones stays missing) and leaves the roles as it found them: provisioning never alters a
// role it did not create. Without a difference the missing role is created.
func TestProvisioningRefusesAnExistingRoleWithOtherAttributes(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ctx := context.Background()
	super := d.OpenSuperuser(t)
	suffixes := []string{"missing"}
	for flips := range 1 << len(roleAttributes) {
		suffixes = append(suffixes, fmt.Sprintf("flips%02d", flips))
	}
	names := scratchRoles(t, super, suffixes...)
	missing, existing := names[0], names[1:]
	// the attributes each existing role has: the design's for a role that does not bypass, with
	// the attributes of the bits of flips inverted
	has := make([][]bool, len(existing))
	for flips, name := range existing {
		has[flips] = []bool{true, false, false, false, false, false}
		var alter strings.Builder
		for i, attribute := range roleAttributes {
			has[flips][i] = has[flips][i] != (flips&(1<<i) != 0)
			alter.WriteString(" " + attributeWord(attribute, has[flips][i]))
		}
		createRole(t, super, name, "pw", "")
		if _, err := super.ExecContext(context.Background(), "ALTER ROLE "+
			pgx.Identifier{name}.Sanitize()+alter.String()); err != nil {
			t.Fatal(err)
		}
	}
	state := fmt.Sprintf(`SELECT string_agg(format('%%s %%s %%s %%s %%s %%s %%s', rolname,
		rolcanlogin, rolsuper, rolcreaterole, rolcreatedb, rolreplication, rolbypassrls), ','
		ORDER BY rolname) FROM pg_roles WHERE rolname IN (%s)`, quoted(existing...))
	for _, bypass := range []bool{false, true} {
		var roles []bootstrap.Role
		var want []bootstrap.RoleAttributeError
		for flips, name := range existing {
			roles = append(roles, bootstrap.NewRole(name, "other", bypass))
			for i, attribute := range roleAttributes {
				if needed := i == 0 || (i == 5 && bypass); has[flips][i] != needed {
					want = append(want, refusal(name, attribute, has[flips][i]))
				}
			}
		}
		roles = append(roles, bootstrap.NewRole(missing, "pw", false))
		if _, err := super.ExecContext(ctx, "DROP ROLE IF EXISTS "+
			pgx.Identifier{missing}.Sanitize()); err != nil {
			t.Fatal(err)
		}
		before := column(t, super, state)
		err := bootstrap.Provision(ctx, super, roles)
		if got := refusals(t, err); !slices.Equal(got, want) {
			t.Errorf("bypass %v: refused %v, want %v", bypass, got, want)
		}
		if after := column(t, super, state); !slices.Equal(after, before) {
			t.Errorf("bypass %v: provisioning altered the roles: %q, was %q", bypass, after,
				before)
		}
		if n := column(t, super, `SELECT count(*)::text FROM pg_roles WHERE rolname = `+
			quoted(missing)); n[0] != "0" {
			t.Errorf("bypass %v: the missing role is created next to refused roles", bypass)
		}
	}
	// alone, the missing role is created
	if err := bootstrap.Provision(ctx, super, []bootstrap.Role{
		bootstrap.NewRole(missing, "pw", false)}); err != nil {
		t.Fatal(err)
	}
	if n := column(t, super, `SELECT count(*)::text FROM pg_roles WHERE rolname = `+
		quoted(missing)); n[0] != "1" {
		t.Errorf("the missing role is not created: %v", n)
	}
}

// A role is refused also for what it is a member of, however right its attributes: it can do what
// the role does (a role with BYPASSRLS, the owner of the tables, a predefined role), and for a
// default tenant set for it, which every connection of the role then carries. Settings of the role
// that no policy reads are accepted, in a database or not.
func TestProvisioningRefusesAMembershipAndADefaultTenant(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	super := d.OpenSuperuser(t)
	names := scratchRoles(t, super, "app", "group", "plain", "grantor")
	app, group, plain := pgx.Identifier{names[0]}.Sanitize(), pgx.Identifier{names[1]}.Sanitize(),
		pgx.Identifier{names[2]}.Sanitize()
	createRole(t, super, names[0], "pw", "")
	createRole(t, super, names[1], "pw", "BYPASSRLS")
	createRole(t, super, names[2], "pw", "")
	createRole(t, super, names[3], "pw", "")
	grantor := pgx.Identifier{names[3]}.Sanitize()
	db := pgx.Identifier{column(t, super, `SELECT current_database()`)[0]}.Sanitize()
	refused := func(have, want string) bootstrap.RoleAttributeError {
		return bootstrap.RoleAttributeError{Role: names[0], Have: have, Want: want}
	}
	member := func(role string) bootstrap.RoleAttributeError {
		return refused("membership of "+role, "no membership")
	}
	tenant := refused("a default app.tenant_id", "none")
	for _, tc := range []struct {
		name, set, unset string
		want             []bootstrap.RoleAttributeError
	}{
		// first: a session that has set the name in one case stores it in that case afterwards
		{"a default tenant in another case", "ALTER ROLE " + app + ` SET "App.Tenant_Id" = '42'`,
			"ALTER ROLE " + app + ` RESET "App.Tenant_Id"`, []bootstrap.RoleAttributeError{tenant}},
		{"nothing", "SELECT 1", "SELECT 1", nil},
		{"a role with BYPASSRLS", "GRANT " + group + " TO " + app,
			"REVOKE " + group + " FROM " + app, []bootstrap.RoleAttributeError{member(names[1])}},
		{"a predefined role", "GRANT pg_read_all_data TO " + app,
			"REVOKE pg_read_all_data FROM " + app,
			[]bootstrap.RoleAttributeError{member("pg_read_all_data")}},
		{"a role granted twice, by two grantors",
			"GRANT " + group + " TO " + grantor + " WITH ADMIN OPTION; GRANT " + group + " TO " +
				app + "; GRANT " + group + " TO " + app + " GRANTED BY " + grantor,
			"REVOKE " + group + " FROM " + app + "; REVOKE " + group + " FROM " + app +
				" GRANTED BY " + grantor + "; REVOKE " + group + " FROM " + grantor,
			[]bootstrap.RoleAttributeError{member(names[1])}},
		{"a member of the role", "GRANT " + app + " TO " + plain,
			"REVOKE " + app + " FROM " + plain, nil},
		{"a role with no power", "GRANT " + plain + " TO " + app,
			"REVOKE " + plain + " FROM " + app, []bootstrap.RoleAttributeError{member(names[2])}},
		{"a default tenant", "ALTER ROLE " + app + " SET app.tenant_id = '42'",
			"ALTER ROLE " + app + " RESET app.tenant_id", []bootstrap.RoleAttributeError{tenant}},
		{"a default tenant in a database", "ALTER ROLE " + app + " IN DATABASE " + db +
			" SET app.tenant_id = '42'", "ALTER ROLE " + app + " IN DATABASE " + db +
			" RESET app.tenant_id", []bootstrap.RoleAttributeError{tenant}},
		{"a default tenant of the role and of the role in a database",
			"ALTER ROLE " + app + " SET app.tenant_id = '42'; ALTER ROLE " + app + " IN DATABASE " +
				db + " SET app.tenant_id = '43'", "ALTER ROLE " + app + " RESET app.tenant_id; " +
				"ALTER ROLE " + app + " IN DATABASE " + db + " RESET app.tenant_id",
			[]bootstrap.RoleAttributeError{tenant}},
		{"another setting", "ALTER ROLE " + app + " SET statement_timeout = '1min'",
			"ALTER ROLE " + app + " RESET statement_timeout", nil},
		{"another setting of the namespace", "ALTER ROLE " + app + " SET app.tenant_idx = '42'",
			"ALTER ROLE " + app + " RESET app.tenant_idx", nil},
		{"all of them, in order",
			"ALTER ROLE " + app + " SUPERUSER; GRANT " + group + " TO " + app + "; GRANT " + plain +
				" TO " + app + "; ALTER ROLE " + app + " SET app.tenant_id = '42'",
			"ALTER ROLE " + app + " NOSUPERUSER; ALTER ROLE " + app + " RESET app.tenant_id; " +
				"REVOKE " + group + ", " + plain + " FROM " + app,
			[]bootstrap.RoleAttributeError{refusal(names[0], "SUPERUSER", true), member(names[1]),
				member(names[2]), tenant}},
	} {
		if _, err := super.Exec(tc.set); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		err := bootstrap.Provision(context.Background(), super,
			[]bootstrap.Role{bootstrap.NewRole(names[0], "pw", false)})
		if got := refusals(t, err); !slices.Equal(got, tc.want) {
			t.Errorf("%s: refused %v, want %v", tc.name, got, tc.want)
		}
		if _, err := super.Exec(tc.unset); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
}

// The error says which role, which attribute it has, which it needs, and what to do about it.
func TestARefusalNamesTheRoleAndTheAttribute(t *testing.T) {
	t.Parallel()
	err := &bootstrap.RoleAttributeError{Role: "marketplace_app", Have: "BYPASSRLS",
		Want: "NOBYPASSRLS"}
	for _, want := range []string{`"marketplace_app"`, "BYPASSRLS", "NOBYPASSRLS", "never alters"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%q does not say %q", err, want)
		}
	}
}

// Of two provisioners that find a role missing, the one that waited for the other's lock finds it
// created when it asks again, leaves it as the other created it, and refuses it when the other
// created it with more power than the design allows.
func TestOfTwoProvisionersOneCreatesTheRole(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, theirs string
		refused      []string // the attributes of theirs that provisioning refuses
	}{
		{"as wanted", "", nil},
		{"with more power", "BYPASSRLS CREATEDB", []string{"CREATEDB", "BYPASSRLS"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raced, trips, err := provisionWhileAnotherCreates(t, tc.theirs)
			var want []bootstrap.RoleAttributeError
			for _, attribute := range tc.refused {
				want = append(want, refusal(raced, attribute, true))
			}
			if !slices.Equal(refusals(t, err), want) {
				t.Errorf("the provisioner that waited: %v, want %v refused", err, want)
			}
			if trips != 4 {
				t.Errorf("the provisioner that waited: %d round trips, want 4 (ask, lock, ask,"+
					" unlock)", trips)
			}
		})
	}
}

// provisionWhileAnotherCreates runs a provisioner of a role that is missing, which waits for the
// lock another provisioner holds, while the other creates the role as theirs (CREATE ROLE's
// attributes) and lets go. It returns the role, the provisioner's round trips and what it returned;
// the role the other created is as the other created it, and can be logged in as with "theirs".
func provisionWhileAnotherCreates(t *testing.T, theirs string) (string, int64, error) {
	t.Helper()
	d := testpg.Get(t)
	ctx, cancel := context.WithCancel(context.Background())
	super := d.OpenSuperuser(t)
	raced := scratchRoles(t, super, "raced")[0]
	other, err := super.Conn(ctx) // the other provisioner, which holds the lock
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	var holder int
	if err := other.QueryRowContext(ctx, `SELECT pg_backend_pid()
		FROM (SELECT pg_advisory_lock($1)) AS l`, bootstrap.RolesLock).Scan(&holder); err != nil {
		t.Fatal(err)
	}
	waiter, turns := testpg.DeployCounting(t, d.SuperuserDSN())
	waiter.SetMaxOpenConns(1) // the provisioner runs on the backend asked for its pid
	var waiting int
	if err := waiter.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&waiting); err != nil {
		t.Fatal(err)
	}
	before := trips(turns)
	done, exited := make(chan error, 1), make(chan struct{})
	t.Cleanup(func() { cancel(); <-exited }) // before the role is dropped
	go func() {
		defer close(exited)
		done <- bootstrap.Provision(ctx, waiter,
			[]bootstrap.Role{bootstrap.NewRole(raced, "mine", false)})
	}()
	testpg.WaitBlockedOn(t, super, waiting, holder, done)
	createRole(t, other, raced, "theirs", theirs)
	_, err = other.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, bootstrap.RolesLock)
	if err != nil {
		t.Fatal(err)
	}
	err = <-done
	if loginErr := login(ctx, d, raced, "theirs"); loginErr != nil {
		t.Fatalf("the role is not as the other created it: %v", loginErr)
	}
	return raced, trips(turns) - before, err
}

// trips is what a pool counted so far, the turns that only prepared statements included: a deploy
// is a process of its own, whose connections prepare each statement they use.
func trips(turns *testpg.Turns) int64 { return turns.Count() + turns.Setups() }

// scratchRoles returns names of roles of the test's own, dropped when it ends: roles are the
// cluster's, so the names have a prefix of their own.
func scratchRoles(t *testing.T, super *sql.DB, suffixes ...string) []string {
	t.Helper()
	var b [6]byte
	rand.Read(b[:])
	names := make([]string, len(suffixes))
	for i, suffix := range suffixes {
		names[i] = "mkt_scratch_" + hex.EncodeToString(b[:]) + "_" + suffix
	}
	t.Cleanup(func() {
		for _, name := range names {
			_, err := super.Exec("DROP ROLE IF EXISTS " + pgx.Identifier{name}.Sanitize())
			if err != nil {
				t.Errorf("role %s is left behind: %v", name, err)
			}
		}
	})
	return names
}

// createRole creates the login role with the password and the attributes (CREATE ROLE's words,
// "BYPASSRLS"), as another provisioner would.
func createRole(t *testing.T, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, name, password, attributes string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), "CREATE ROLE "+
		pgx.Identifier{name}.Sanitize()+" LOGIN "+attributes+" PASSWORD "+
		quoted(password)); err != nil {
		t.Fatal(err)
	}
}

// quoted is the SQL list of the strings as literals.
func quoted(values ...string) string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = "'" + strings.ReplaceAll(v, "'", "''") + "'"
	}
	return strings.Join(out, ", ")
}

// login connects to d as role with the password.
func login(ctx context.Context, d *testpg.DB, role, password string) error {
	u, err := url.Parse(d.SuperuserDSN())
	if err != nil {
		return err
	}
	u.User = url.UserPassword(role, password)
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		return err
	}
	defer db.Close()
	return db.PingContext(ctx)
}

// Migrations are declarative: tables, constraints, indexes, generated columns, policies, privileges
// and nothing that stores code in the database, DBOS's own migrations excepted (dbosCode). Business
// rules are statements of the modules' own sqlgen configurations (ARCHITECTURE.md, "What the
// database guarantees"). Asked of the database the migrations produced, not of their text, which
// any spelling can hide from.
func TestMigrationsStoreNoCode(t *testing.T) {
	t.Parallel()
	for _, what := range ours(t, found(t, testpg.Get(t).Open(t, platform.RoleOperator, false))) {
		t.Errorf("the migrations store code: %s", what)
	}
}

// The application's role has of DBOS's schema what its checkout, its webhook and its workers need,
// and no other role but the owner anything.
func TestWhatTheApplicationMayDoWithDBOS(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	got := strings.Join(column(t, d.Open(t, platform.RoleOperator, false), `
		WITH granted AS (
			SELECT 'schema ' || n.nspname AS what, a.grantee, a.privilege_type
			FROM pg_namespace n, aclexplode(n.nspacl) a
			WHERE n.nspname = 'dbos' AND a.grantee <> n.nspowner
			UNION ALL SELECT c.relname::text, a.grantee, a.privilege_type
			FROM pg_class c, aclexplode(c.relacl) a
			WHERE c.relnamespace = 'dbos'::regnamespace AND a.grantee <> c.relowner
			UNION ALL SELECT c.relname || '.' || t.attname, a.grantee, a.privilege_type
			FROM pg_class c JOIN pg_attribute t ON t.attrelid = c.oid, aclexplode(t.attacl) a
			WHERE c.relnamespace = 'dbos'::regnamespace
			UNION ALL SELECT 'function ' || p.proname, a.grantee, a.privilege_type
			FROM pg_proc p, aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a
			WHERE p.pronamespace = 'dbos'::regnamespace AND a.grantee <> p.proowner
		)
		SELECT CASE grantee WHEN 0 THEN 'PUBLIC' ELSE grantee::regrole::text END || ' ' || what ||
			': ' || string_agg(privilege_type, ', ' ORDER BY privilege_type)
		FROM granted GROUP BY grantee, what ORDER BY 1`), "\n")
	want := strings.ReplaceAll(`application_versions: INSERT, SELECT, UPDATE
dbos_migrations: SELECT
function enqueue_workflow: EXECUTE
function send_message: EXECUTE
notifications: INSERT, SELECT, UPDATE
operation_outputs: INSERT, SELECT
queues: INSERT, SELECT, UPDATE
schema dbos: USAGE
workflow_input: INSERT, SELECT
workflow_output: INSERT, SELECT, UPDATE
workflow_schedules: SELECT
workflow_status: INSERT, SELECT, UPDATE`, "\n", "\nmarketplace_app ")
	if want = "marketplace_app " + want; got != want {
		t.Errorf("granted:\n%s\nwant:\n%s", got, want)
	}
}

// The check finds each kind of code, and only those: every case runs in a transaction that is
// rolled back, as the superuser, against the migrated database.
func TestStoredCodeFindsEachKind(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	super := d.OpenSuperuser(t)
	const fn = `CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'; `
	const trg = `CREATE TABLE t (i int); CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS
		'BEGIN RETURN NEW; END'; `
	for _, tc := range []struct {
		name, ddl string
		want      string // a kind that must be listed ("" when nothing may be)
	}{
		{"a function", fn, "function"},
		{"a procedure", `CREATE PROCEDURE p() LANGUAGE sql AS 'SELECT 1'`, "function"},
		{"an aggregate", `CREATE AGGREGATE a(int) (sfunc = int4pl, stype = int)`, "function"},
		{"a trigger", trg + `CREATE TRIGGER x BEFORE INSERT ON t FOR EACH ROW
			EXECUTE FUNCTION tf()`, "trigger"},
		{"a constraint trigger", trg + `CREATE CONSTRAINT TRIGGER x AFTER INSERT ON t
			FOR EACH ROW EXECUTE FUNCTION tf()`, "trigger"},
		{"an event trigger", `CREATE FUNCTION ef() RETURNS event_trigger LANGUAGE plpgsql AS
			'BEGIN END'; CREATE EVENT TRIGGER x ON ddl_command_end EXECUTE FUNCTION ef()`,
			"event trigger"},
		{"a rule on a table", `CREATE TABLE t (i int); CREATE RULE r AS ON UPDATE TO t DO INSTEAD
			NOTHING`, "rule"},
		{"a rule on a view", `CREATE VIEW v AS SELECT 1 AS i; CREATE RULE r AS ON INSERT TO v DO
			INSTEAD NOTHING`, "rule"},
		{"an operator", `CREATE OPERATOR === (LEFTARG = int, RIGHTARG = int, FUNCTION = int4eq)`,
			"operator"},
		{"a cast", `CREATE DOMAIN dom AS int; CREATE CAST (dom AS text) WITH INOUT`, "cast"},
		{"a language", `CREATE LANGUAGE plx HANDLER plpgsql_call_handler`, "language"},
		{"an extension", `CREATE EXTENSION pgcrypto`, "extension"},
		// a block runs once and stores nothing, unless what it runs stores something
		{"a block that creates a function", `DO 'BEGIN EXECUTE ''CREATE FUNCTION f() RETURNS int
			LANGUAGE sql AS $f$SELECT 1$f$''; END'`, "function"},
		{"a block that creates nothing", `DO $$ BEGIN PERFORM 1; END $$`, ""},
		// declarative objects are not code
		{"a view of a function", `CREATE VIEW v AS SELECT length('x') AS n`, ""},
		{"columns named like code", `CREATE TABLE t ("language" text, rule text, "trigger" text);
			COMMENT ON TABLE t IS $$CREATE FUNCTION is not stored$$`, ""},
		{"a policy, a domain, an index", `CREATE TABLE t (i int); ALTER TABLE t ENABLE ROW LEVEL
			SECURITY; CREATE POLICY p ON t USING (i > 0);
			CREATE DOMAIN pos AS int CHECK (VALUE > 0); CREATE INDEX ON t ((i + 1))`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tx, err := super.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatal(err)
			}
			got := ours(t, found(t, tx))
			if tc.want == "" {
				if len(got) != 0 {
					t.Errorf("listed %v, want nothing", got)
				}
				return
			}
			if !slices.ContainsFunc(got, func(w string) bool {
				return strings.HasPrefix(w, tc.want)
			}) {
				t.Errorf("listed %v, want a %s", got, tc.want)
			}
		})
	}
}
