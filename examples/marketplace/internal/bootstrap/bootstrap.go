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

// ProvisionRoles creates the three database roles when they do not exist. admin is a superuser (or
// a role that can create roles), through pgx's database/sql driver (the queries name pgx's
// QueryExecMode): roles are cluster-wide, so this is provisioning, not a migration.
// It is safe to run repeatedly, and concurrently with admin connections to the same database (the
// lock that serialises provisioners is the database's); existing roles keep their password. When
// every role exists it costs one round trip on a new connection (nothing is prepared first). An
// empty password is refused: PostgreSQL would make a role without one.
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

// role is a login role to provision: its name, its password and whether it bypasses row-level
// security. None is a superuser.
type role struct {
	name, password string
	bypassRLS      bool
}

// rolesLock serialises provisioners that found roles missing.
const rolesLock int64 = 0x6d6b74_726f6c

// missingRoles is the DDL that creates the roles of the arrays that do not exist, one statement a
// row: the database decides which are missing, and quotes the names and the passwords (role DDL
// takes no placeholders).
const missingRoles = `
SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER %s PASSWORD %L', r.name,
              CASE WHEN r.bypass THEN 'BYPASSRLS' ELSE 'NOBYPASSRLS' END, r.password)
FROM unnest($1::text[], $2::text[], $3::bool[]) WITH ORDINALITY AS r(name, password, bypass, n)
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r.name)
ORDER BY r.n`

// provision creates the roles that do not exist. The first question needs no lock: a role, once
// there, stays. When some are missing it asks again under a lock, so that of two provisioners one
// creates them and the other finds them.
func provision(ctx context.Context, admin *sql.DB, roles []role) error {
	conn, err := admin.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if ddl, err := creations(ctx, conn, roles); err != nil || len(ddl) == 0 {
		return err
	}
	// statements without arguments go as simple queries: one round trip, nothing prepared
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT pg_advisory_lock(%d)",
		rolesLock)); err != nil {
		return err
	}
	defer conn.ExecContext(context.WithoutCancel(ctx),
		fmt.Sprintf("SELECT pg_advisory_unlock(%d)", rolesLock))
	ddl, err := creations(ctx, conn, roles)
	if err != nil || len(ddl) == 0 {
		return err
	}
	// one simple query: one transaction, all or none
	if _, err := conn.ExecContext(ctx, strings.Join(ddl, ";\n")); err != nil {
		return fmt.Errorf("bootstrap: create roles: %w", err)
	}
	return nil
}

// creations returns the DDL of missingRoles for roles.
func creations(ctx context.Context, conn *sql.Conn, roles []role) ([]string, error) {
	names, passwords, bypass := make([]string, len(roles)), make([]string, len(roles)),
		make([]bool, len(roles))
	for i, r := range roles {
		names[i], passwords[i], bypass[i] = r.name, r.password, r.bypassRLS
	}
	rows, err := conn.QueryContext(ctx, missingRoles, pgx.QueryExecModeExec, names, passwords,
		bypass)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ddl []string
	for rows.Next() {
		var stmt string
		if err := rows.Scan(&stmt); err != nil {
			return nil, err
		}
		ddl = append(ddl, stmt)
	}
	return ddl, rows.Err()
}
