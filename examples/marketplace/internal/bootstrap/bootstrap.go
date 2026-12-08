// Package bootstrap assembles the application's modules in dependency order, and installs DBOS,
// which runs its durable workflows (internal/payflow): the one place that knows the whole list.
// Production uses it from a deploy job, tests from internal/testpg.
package bootstrap

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"log/slog"
	"os"

	"github.com/dbos-inc/dbos-transact-golang/dbos"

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
// a role that can create roles): roles are cluster-wide, so this is provisioning, not a migration.
// It is safe to run concurrently and repeatedly; existing roles keep their password.
func ProvisionRoles(ctx context.Context, admin *sql.DB, pw Passwords) error {
	conn, err := admin.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	const lock = 0x6d6b74_726f6c
	if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", int64(lock)); err != nil {
		return err
	}
	defer conn.ExecContext(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", int64(lock))
	for _, r := range []struct{ name, pw, attrs string }{
		{platform.RoleOwner, pw.Owner, "NOSUPERUSER NOBYPASSRLS"},
		{platform.RoleApp, pw.App, "NOSUPERUSER NOBYPASSRLS"},
		{platform.RoleOperator, pw.Operator, "NOSUPERUSER BYPASSRLS"},
	} {
		var exists bool
		if err := conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = "+
			"$1)", r.name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		// Role DDL takes no placeholders: the names are constants of this package, the password is
		// quoted.
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN %s PASSWORD %s",
			r.name, r.attrs, quoteLiteral(r.pw))); err != nil {
			return fmt.Errorf("bootstrap: create role %s: %w", r.name, err)
		}
	}
	return nil
}

func quoteLiteral(s string) string {
	out := []byte{'\''}
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			out = append(out, '\'')
		}
		out = append(out, s[i])
	}
	return string(append(out, '\''))
}
