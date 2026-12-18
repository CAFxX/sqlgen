// Package bootstrap assembles the application's modules in dependency order, and installs DBOS,
// which runs its durable workflows (internal/payflow): the one place that knows the whole list.
// Production uses it from a deploy job, tests from internal/testpg.
package bootstrap

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/audit"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
)

//go:embed migrations/*.sql
var grants embed.FS

// Migrations are every module's migrations, dependencies first: a module may reference only modules
// above it. The last set is what the application may do with DBOS's schema, which must exist
// (Migrate).
func Migrations() []migrate.Module {
	return []migrate.Module{
		platform.Migrations(),
		tenants.Migrations(),
		catalog.Migrations(),
		sellers.Migrations(),
		audit.Migrations(),
		pricing.Migrations(),
		inventory.Migrations(),
		orders.Migrations(),
		payments.Migrations(),
		fulfillment.Migrations(),
		ledger.Migrations(),
		{Name: "dbos", FS: grants, Dir: "migrations"},
	}
}

// Migrate installs or upgrades DBOS's system tables (its own migrations, in schema dbos, including
// the stored code it brings: see ARCHITECTURE.md) and applies every pending migration. ownerURL is
// a connection URL of platform.RoleOwner. The application launches DBOS without migrating.
func Migrate(ctx context.Context, ownerURL string) error {
	// DBOS reports each of its migrations at Info: a deploy that wants them has its own logger.
	quiet := slog.New(slog.NewTextHandler(os.Stderr,
		&slog.HandlerOptions{Level: slog.LevelWarn}))
	if err := dbos.Migrate(ctx, ownerURL, dbos.WithMigrateLogger(quiet)); err != nil {
		return fmt.Errorf("bootstrap: migrate DBOS: %w", err)
	}
	db, err := sql.Open("pgx", ownerURL)
	if err != nil {
		return err
	}
	defer db.Close()
	return migrate.Apply(ctx, db, Migrations()...)
}

// Passwords of the three database roles.
type Passwords struct{ Owner, App, Operator string }

// ProvisionRoles creates the three database roles when they do not exist, and checks the roles
// that do: each must have exactly the attributes the design needs (login, no superuser, no
// CREATEROLE, CREATEDB or REPLICATION, and BYPASSRLS only for the control plane), be a member of no
// role, and have no default tenant of its own (ALTER ROLE ... SET app.tenant_id), or provisioning
// fails with a *RoleAttributeError for each way it is not, and creates nothing: it never alters a
// role it did not create. admin is a superuser (or a role that can create roles), through pgx's
// database/sql driver (the queries name pgx's QueryExecMode): roles are cluster-wide, so this is
// provisioning, not a migration.
// It is safe to run repeatedly, and concurrently with admin connections to the same database (the
// lock that serialises provisioners is the database's); existing roles keep their password. When
// every role exists as it should it costs one round trip on a new connection (nothing is prepared
// first). An empty password is refused: PostgreSQL would make a role without one.
func ProvisionRoles(ctx context.Context, admin *sql.DB, pw Passwords) error {
	if pw.Owner == "" || pw.App == "" || pw.Operator == "" {
		return errors.New("bootstrap: a role without a password")
	}
	return provision(ctx, admin, []role{
		{platform.RoleOwner, pw.Owner, false},
		{platform.RoleApp, pw.App, false},
		{platform.RoleOperator, pw.Operator, true},
	})
}

// RoleAttributeError reports an existing role that is not as the design needs it: Have and Want
// are what it has and what it needs, an attribute as PostgreSQL spells it (SUPERUSER and
// NOSUPERUSER), a membership, or a default tenant. A role with more power than the application
// needs is a wall that is not there (BYPASSRLS ends the tenants' isolation by row-level security;
// so does membership of a role that has it, or a default tenant), so provisioning refuses it
// instead of reporting it provisioned.
type RoleAttributeError struct{ Role, Have, Want string }

func (e *RoleAttributeError) Error() string {
	return fmt.Sprintf("bootstrap: role %q has %s, the marketplace needs %s (provisioning never "+
		"alters an existing role)", e.Role, e.Have, e.Want)
}

// role is a login role to provision: its name, its password and whether it bypasses row-level
// security. None is a superuser.
type role struct {
	name, password string
	bypassRLS      bool
}

// rolesLock serialises provisioners that found roles missing.
const rolesLock int64 = 0x6d6b74_726f6c

// inspection is the one question provisioning asks, of the roles of the arrays: a row for each that
// does not exist, with the DDL that creates it (role DDL takes no placeholders, so the database
// quotes the names and the passwords), and a row for each way an existing role is not as the design
// needs it, as what it has and what it needs: an attribute that differs; a membership (a member
// inherits the role's privileges and can SET ROLE to it, BYPASSRLS included); a default of the
// tenant context (app.tenant_id, which the policies read, spelled in any case: PostgreSQL keeps a
// custom setting's name as given and matches it without regard to case) set for the role. The
// database decides all of it, so that provisioning a database whose roles are right is this one
// query.
const inspection = `
SELECT r.name,
       CASE WHEN p.oid IS NULL THEN format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEROLE
              NOCREATEDB NOREPLICATION %s PASSWORD %L', r.name,
              CASE WHEN r.bypass THEN 'BYPASSRLS' ELSE 'NOBYPASSRLS' END, r.password) END,
       x.have, x.want
FROM unnest($1::text[], $2::text[], $3::bool[]) WITH ORDINALITY AS r(name, password, bypass, n)
LEFT JOIN pg_roles p ON p.rolname = r.name
LEFT JOIN LATERAL (
  SELECT a.ord, CASE WHEN a.have THEN '' ELSE 'NO' END || a.attr AS have,
         CASE WHEN a.want THEN '' ELSE 'NO' END || a.attr AS want
  FROM (VALUES (1, 'LOGIN', p.rolcanlogin, true),
               (2, 'SUPERUSER', p.rolsuper, false),
               (3, 'CREATEROLE', p.rolcreaterole, false),
               (4, 'CREATEDB', p.rolcreatedb, false),
               (5, 'REPLICATION', p.rolreplication, false),
               (6, 'BYPASSRLS', p.rolbypassrls, r.bypass)) AS a(ord, attr, have, want)
  WHERE a.have <> a.want
  UNION ALL
  SELECT DISTINCT 7, 'membership of ' || g.rolname, 'no membership'
  FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid WHERE m.member = p.oid
  UNION ALL
  SELECT DISTINCT 8, 'a default app.tenant_id', 'none'
  FROM pg_db_role_setting s, unnest(s.setconfig) AS c
  WHERE s.setrole = p.oid AND lower(split_part(c, '=', 1)) = 'app.tenant_id'
) AS x(ord, have, want) ON true
WHERE p.oid IS NULL OR x.have IS NOT NULL
ORDER BY r.n, x.ord, x.have`

// provision creates the roles that do not exist, and refuses those that are not as the design
// needs. The first question needs no lock: a role, once there, stays. When some are missing it asks
// again under a lock, so that of two provisioners one creates them and the other finds them (and
// checks them as the other created them).
func provision(ctx context.Context, admin *sql.DB, roles []role) error {
	conn, err := admin.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if ddl, err := inspect(ctx, conn, roles); err != nil || len(ddl) == 0 {
		return err
	}
	// statements without arguments go as simple queries: one round trip, nothing prepared
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT pg_advisory_lock(%d)",
		rolesLock)); err != nil {
		return err
	}
	defer conn.ExecContext(context.WithoutCancel(ctx),
		fmt.Sprintf("SELECT pg_advisory_unlock(%d)", rolesLock))
	ddl, err := inspect(ctx, conn, roles)
	if err != nil || len(ddl) == 0 {
		return err
	}
	// one simple query: one transaction, all or none
	if _, err := conn.ExecContext(ctx, strings.Join(ddl, ";\n")); err != nil {
		return fmt.Errorf("bootstrap: create roles: %w", err)
	}
	return nil
}

// inspect asks inspection about roles: the DDL of those to create, or the error that joins a
// *RoleAttributeError for each attribute that is not as the design needs (nothing is created then).
func inspect(ctx context.Context, conn *sql.Conn, roles []role) ([]string, error) {
	names, passwords, bypass := make([]string, len(roles)), make([]string, len(roles)),
		make([]bool, len(roles))
	for i, r := range roles {
		names[i], passwords[i], bypass[i] = r.name, r.password, r.bypassRLS
	}
	rows, err := conn.QueryContext(ctx, inspection, pgx.QueryExecModeExec, names, passwords,
		bypass)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ddl []string
	var wrong []error
	for rows.Next() {
		var name string
		var create, have, want sql.NullString
		if err := rows.Scan(&name, &create, &have, &want); err != nil {
			return nil, err
		}
		if create.Valid {
			ddl = append(ddl, create.String)
		} else {
			wrong = append(wrong, &RoleAttributeError{name, have.String, want.String})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ddl, errors.Join(wrong...)
}
