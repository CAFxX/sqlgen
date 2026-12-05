package tenants_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// inTenant runs fn in a transaction with the tenant context a scoped pipeline sets, or none when
// tenant is 0.
func inTenant(t *testing.T, db *sql.DB, tenant platform.TenantID, fn func(tx *sql.Tx)) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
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
	fn(tx)
}

func names(t *testing.T, tx *sql.Tx) string {
	t.Helper()
	rows, err := tx.Query("SELECT display_name FROM tenants.parties ORDER BY display_name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return strings.Join(out, ",")
}

// Row-level security is the second wall behind the explicit tenant predicates: without a tenant
// context nothing is visible, with one only that tenant's rows are, and the table owner is bound by
// it too (FORCE).
func TestRowLevelSecurity(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, b := d.NewTenant(t), d.NewTenant(t)
	operator := d.Open(t, platform.RoleOperator, true)
	app := d.Open(t, platform.RoleApp, true)
	owner := d.Open(t, platform.RoleOwner, true)

	for tenant, name := range map[platform.TenantID]string{a: "Alice", b: "Bob"} {
		if _, err := operator.Exec(
			`INSERT INTO tenants.parties (tenant_id, kind, display_name) VALUES ($1, 'person', $2)`,
			int64(tenant), name); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("no tenant context sees nothing", func(t *testing.T) {
		inTenant(t, app, 0, func(tx *sql.Tx) {
			if got := names(t, tx); got != "" {
				t.Fatalf("app without context sees %q", got)
			}
		})
	})
	t.Run("a tenant sees only its rows", func(t *testing.T) {
		inTenant(t, app, a, func(tx *sql.Tx) {
			if got := names(t, tx); got != "Alice" {
				t.Fatalf("tenant a sees %q", got)
			}
		})
		inTenant(t, app, b, func(tx *sql.Tx) {
			if got := names(t, tx); got != "Bob" {
				t.Fatalf("tenant b sees %q", got)
			}
		})
	})
	t.Run("a tenant cannot write another tenant's rows", func(t *testing.T) {
		inTenant(t, app, a, func(tx *sql.Tx) {
			_, err := tx.Exec(
				`INSERT INTO tenants.parties (tenant_id, kind, display_name) VALUES ($1, 'person',
					'Mallory')`, int64(b))
			if platform.SQLState(err) != "42501" {
				t.Fatalf("insert under another tenant: %v, want SQLSTATE 42501 (row-level "+
					"security violation)", err)
			}
		})
		inTenant(t, app, a, func(tx *sql.Tx) {
			for _, stmt := range []string{`UPDATE tenants.parties SET display_name = 'x'`,
				`DELETE FROM tenants.parties WHERE display_name = 'Bob'`} {
				res, err := tx.Exec(stmt)
				if n, _ := res.RowsAffected(); err != nil || n > 1 {
					t.Fatalf("%s: %d rows, %v", stmt, n, err)
				}
			}
			if got := names(t, tx); got != "x" {
				t.Fatalf("after the writes tenant a sees %q: only its own row may change", got)
			}
		})
		var got string
		if err := operator.QueryRow(
			`SELECT string_agg(display_name, ',' ORDER BY display_name) FROM tenants.parties
				WHERE tenant_id IN ($1, $2)`,
			int64(a), int64(b)).Scan(&got); err != nil || got != "Alice,Bob" {
			t.Fatalf("the rolled back writes left %q, %v", got, err)
		}
	})
	t.Run("the table owner is bound too (FORCE ROW LEVEL SECURITY)", func(t *testing.T) {
		inTenant(t, owner, 0, func(tx *sql.Tx) {
			if got := names(t, tx); got != "" {
				t.Fatalf("owner without context sees %q", got)
			}
		})
		inTenant(t, owner, b, func(tx *sql.Tx) {
			if got := names(t, tx); got != "Bob" {
				t.Fatalf("owner under tenant b sees %q", got)
			}
		})
	})
	t.Run("the tenants table shows a tenant only itself", func(t *testing.T) {
		inTenant(t, app, a, func(tx *sql.Tx) {
			var n int
			if err := tx.QueryRow(`SELECT count(*) FROM tenants.tenants`).Scan(&n); err != nil ||
				n != 1 {
				t.Fatalf("tenants visible to a tenant: %d, %v", n, err)
			}
			// Not even its own row, with its own tenant context: no write privilege (SQLSTATE
			// 42501).
			for name, stmt := range map[string]string{
				"insert with an explicit id": fmt.Sprintf(
					`INSERT INTO tenants.tenants (id, slug, name, currency) OVERRIDING SYSTEM VALUE
						VALUES (%d, 'sneaky', 'Sneaky', 'EUR')`, int64(a)+100000),
				"insert": `INSERT INTO tenants.tenants (slug, name, currency) VALUES ('sneaky',
					'Sneaky', 'EUR')`,
				"update": `UPDATE tenants.tenants SET currency = 'JPY'`,
				"delete": `DELETE FROM tenants.tenants`,
			} {
				if _, err := tx.Exec(`SAVEPOINT s`); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(stmt); platform.SQLState(err) != "42501" {
					t.Fatalf("%s on tenants.tenants by a tenant: %v, want 42501", name, err)
				}
				if _, err := tx.Exec(`ROLLBACK TO s`); err != nil {
					t.Fatal(err)
				}
			}
		})
	})
}

// The composite foreign keys hold even where row-level security does not apply (the control plane
// bypasses it): a row of one marketplace cannot reference a row of another.
func TestCompositeForeignKeysBlockCrossTenantReferences(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, b := d.NewTenant(t), d.NewTenant(t)
	operator := d.Open(t, platform.RoleOperator, true)

	mk := func(tenant platform.TenantID, table, cols string, args ...any) int64 {
		t.Helper()
		var id int64
		if err := operator.QueryRow(fmt.Sprintf(`INSERT INTO tenants.%s %s RETURNING id`, table,
			cols), append([]any{int64(tenant)}, args...)...).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	partyB := mk(b, "parties", `(tenant_id, kind, display_name) VALUES ($1, 'person', 'Bob')`)
	if _, err := operator.Exec(
		`INSERT INTO tenants.people (tenant_id, party_id, given_name, family_name) VALUES ($1, $2,
			'Bob', 'B')`, int64(b), partyB); err != nil {
		t.Fatal(err)
	}
	userB := mk(b, "users", `(tenant_id, person_id, email) VALUES ($1, $2, 'bob@example.com')`,
		partyB)
	roleA := mk(a, "roles", `(tenant_id, key, name) VALUES ($1, 'owner', 'Owner')`)
	orgA := mk(a, "parties", `(tenant_id, kind, display_name) VALUES ($1, 'organization', 'Org A')`)
	if _, err := operator.Exec(
		`INSERT INTO tenants.organizations (tenant_id, party_id, legal_name) VALUES ($1, $2,
			'Org A')`, int64(a), orgA); err != nil {
		t.Fatal(err)
	}

	// Tenant a's organization, tenant a's role, tenant b's user: every id exists, just not
	// together.
	_, err := operator.Exec(
		`INSERT INTO tenants.memberships (tenant_id, organization_id, user_id, role_id) VALUES ($1,
			$2, $3, $4)`, int64(a), orgA, userB, roleA)
	if got := platform.Constraint(err); got != "memberships_tenant_id_user_id_fkey" {
		t.Fatalf("cross-tenant membership: constraint %q (%v)", got, err)
	}
	// And the other way: the user's person under the wrong tenant.
	_, err = operator.Exec(
		`INSERT INTO tenants.users (tenant_id, person_id, email) VALUES ($1, $2,
			'mallory@example.com')`, int64(a), partyB)
	if got := platform.Constraint(err); got != "users_tenant_id_person_id_fkey" {
		t.Fatalf("cross-tenant user: constraint %q (%v)", got, err)
	}
}
