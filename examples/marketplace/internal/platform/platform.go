// Package platform is the kernel every module runs on: the database handle, the transaction entry
// points that establish the tenant context, the migration ledger and the shared row-level-security
// helpers.
//
// It owns no business table. Its generated package (internal/platformdb) is the one that owns the
// database handle, the statement cache and the transactions of the application: every other module
// queues its typed operations on a pipeline that comes from here (see DB.Read and DB.Write) and
// keeps its own SQL private.
package platform

import (
	"context"
	"database/sql"
	"embed"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform/internal/platformdb"
)

// Database roles. The application connects as RoleApp, which owns nothing and is subject to
// row-level security. RoleOwner owns the objects and runs migrations (row-level security is FORCEd
// on it as well); RoleOperator is the control plane (tenant provisioning, seeding, cross-tenant
// reports) and bypasses row-level security.
const (
	RoleOwner    = "marketplace_owner"
	RoleApp      = "marketplace_app"
	RoleOperator = "marketplace_operator"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the platform module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "platform", FS: migrations, Dir: "migrations"}
}

// TenantID identifies a marketplace. It must come from authenticated context, never from a request
// parameter.
type TenantID int64

// DB is the application's database: one connection pool, one statement cache.
type DB struct {
	db *sql.DB
	q  *platformdb.Queries
}

// New wraps db. Open db with pgxwire.OpenDB for single-round-trip pipelines.
func New(db *sql.DB, opts ...sqlgen.CacheOption) *DB {
	return &DB{db: db, q: platformdb.New(db, opts...)}
}

// Close releases the statement cache. It does not close the *sql.DB.
func (d *DB) Close() error { return d.q.Close() }

// SQL is the underlying pool, for the few paths that are not pipelines (streaming uses ReadTx).
func (d *DB) SQL() *sql.DB { return d.db }

// Stats are the statement-cache and pipeline-path counters of the application.
func (d *DB) Stats() sqlgen.CacheStats { return d.q.CacheStats() }

// writeTx is the isolation of every write: READ COMMITTED, whatever the server, the role or the
// driver default to. A guard that takes a lock in one statement and reads in the next relies on
// each statement taking a fresh snapshot once the lock is granted, which only READ COMMITTED does.
var writeTx = &sql.TxOptions{Isolation: sql.LevelReadCommitted}

// Read runs fn's queued operations as one read-only transaction on a single snapshot (REPEATABLE
// READ), scoped to the tenant, in one network round trip on the wire path. fn only queues: it may
// be called again on retry.
func (d *DB) Read(ctx context.Context, tenant TenantID, fn func(p *sqlgen.Pipeline) error) error {
	return d.q.PipelineTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true},
		d.scoped(tenant, fn),
		sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
}

// Write runs fn's queued operations as one atomic read-committed transaction scoped to the tenant.
// Deadlocks and serialization failures are retried; fn only queues, so it is safe to run again.
func (d *DB) Write(ctx context.Context, tenant TenantID, fn func(p *sqlgen.Pipeline) error) error {
	return d.q.PipelineTx(ctx, writeTx, d.scoped(tenant, fn), sqlgen.WithTxRetry(
		sqlgen.DefaultRetryPolicy()))
}

// WriteOnce is Write without its retries, for a caller that handles a deadlock, a serialization
// failure or a lock waited for too long itself (a sweep leaves what met one to the next sweep).
func (d *DB) WriteOnce(ctx context.Context, tenant TenantID,
	fn func(p *sqlgen.Pipeline) error) error {
	return d.q.PipelineTx(ctx, writeTx, d.scoped(tenant, fn))
}

func (d *DB) scoped(tenant TenantID, fn func(p *sqlgen.Pipeline) error) func(
	p *platformdb.Pipeline) error {
	return func(p *platformdb.Pipeline) error {
		p.ScopeToTenant(int64(tenant)).AssertFound().Label("tenant scope")
		return fn(p.Runtime())
	}
}

// Control runs fn's queued operations as one transaction without a tenant context: control-plane
// work that spans tenants. Only RoleOperator sees any row there; for RoleApp every tenant-owned
// table is empty.
func (d *DB) Control(ctx context.Context, fn func(p *sqlgen.Pipeline) error) error {
	return d.q.PipelineTx(ctx, writeTx,
		func(p *platformdb.Pipeline) error { return fn(p.Runtime()) },
		sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
}

// InTx is the lane for Go that must read before it decides what to write next (a pipeline cannot):
// fn receives the transaction of one retried, read-committed scope that is tenant-scoped, and every
// module joins it with its own WithTx(tx) (and Close of that view). A serialization failure or
// deadlock anywhere in fn re-runs fn as a whole in a new transaction, tenant scope included;
// modules' views and pipelines flushed inside it never retry on their own. fn may therefore run
// more than once: it must not have effects outside the transaction.
func (d *DB) InTx(ctx context.Context, tenant TenantID, fn func(tx *sql.Tx) error) error {
	return d.q.InTx(ctx, writeTx, func(txq *platformdb.Queries) error {
		if _, err := txq.ScopeToTenant(ctx, int64(tenant)); err != nil {
			return err
		}
		return fn(txq.Tx())
	}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
}

// ReadTx is the streaming lane: a scoped read-only transaction handed to fn as a *sql.Tx, for a
// module's iterator (rows are consumed one at a time and cannot be a pipeline future).
func (d *DB) ReadTx(ctx context.Context, tenant TenantID, fn func(tx *sql.Tx) error) error {
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	txq := d.q.WithTx(tx)
	defer txq.Close()
	if _, err := txq.ScopeToTenant(ctx, int64(tenant)); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Get reads a result of a pipeline that ran, a future or anything that reads several, unless an
// earlier read through err failed; the first error is kept in *err. A use case reads all it queued
// and checks once.
func Get[T any](err *error, f interface{ Get() (T, error) }) (v T) {
	if *err == nil {
		v, *err = f.Get()
	}
	return v
}

// CurrentTenant reports the tenant context of the calling transaction, for tests and diagnostics.
func CurrentTenant(p *sqlgen.Pipeline) *sqlgen.RowFuture[*int64] {
	return platformdb.WrapPipeline(p).CurrentTenant()
}

// RequireReadCommitted queues the check that the transaction runs READ COMMITTED, failing the
// pipeline with an assertion labelled label (AssertionLabel recognises it) otherwise. A module's
// rule that no constraint states is kept by a guard that waits for the concurrent writer it would
// race with (a lock, a row held FOR SHARE) and then reads what that writer committed: only READ
// COMMITTED takes a new snapshot per statement, so under any other level the guard would check
// stale data, and the module refuses to write. Queue it before the guard.
func RequireReadCommitted(p *sqlgen.Pipeline, label string) {
	platformdb.WrapPipeline(p).NeedsReadCommitted().AssertRows(0).Label(label)
}

// RequireEveryTenant queues the check that the transaction's role is one that row-level security
// does not bind (RoleOperator), failing the pipeline otherwise: control-plane work that looks for
// rows of any tenant would, on the application's database, find none and call that an answer.
func RequireEveryTenant(p *sqlgen.Pipeline) {
	platformdb.WrapPipeline(p).SeesEveryTenant().AssertRows(1).Label(
		"the role sees past row-level security, as a pass over every tenant needs")
}

// AssertionLabel returns the label of the assertion that failed the pipeline with err, or "".
func AssertionLabel(err error) string {
	var ae *sqlgen.AssertionError
	if errors.As(err, &ae) {
		return ae.Label
	}
	return ""
}

// Constraint returns the name of the database constraint err violated, or "" when it is not a
// constraint error.
func Constraint(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.ConstraintName
	}
	return ""
}

// SQLState returns the SQLSTATE of a database error, or "".
func SQLState(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code
	}
	return ""
}
