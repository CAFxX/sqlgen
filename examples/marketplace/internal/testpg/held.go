package testpg

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Race runs first's operations in a transaction that stays open (open makes a pipeline of the
// module's generated package over it and returns its Runtime and its Flush), then second's in
// the application's own transaction, which must wait for the first; the first is committed then,
// and Race returns what became of the second. The outcome of the first is read from its futures
// by the caller.
func Race(tb testing.TB, pool *sql.DB, app *platform.DB, tenant platform.TenantID,
	open func(tx *sql.Tx) (*sqlgen.Pipeline, func() error),
	first, second func(*sqlgen.Pipeline)) error {
	tb.Helper()
	tx, pid := BeginScoped(tb, pool, tenant, nil)
	pl, flush := open(tx)
	first(pl)
	if err := flush(); err != nil {
		tb.Fatalf("the first transaction: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- app.Write(context.Background(), tenant, func(p *sqlgen.Pipeline) error {
			second(p)
			return nil
		})
	}()
	WaitBlockedBy(tb, pool, pid, 1, done)
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
	return <-done
}

// BeginScoped opens a transaction on db scoped to the tenant, the way platform.DB scopes its own,
// and returns it with its backend's pid. A test holds it open between a module's operations (a
// pipeline of the module's generated package over the transaction, flushed) to put a second
// transaction in the way of the first. It is rolled back when the test ends, unless it ended it.
func BeginScoped(tb testing.TB, db *sql.DB, tenant platform.TenantID,
	opts *sql.TxOptions) (tx *sql.Tx, pid int) {
	tb.Helper()
	tx, err := db.BeginTx(context.Background(), opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { tx.Rollback() })
	if err := tx.QueryRow(`SELECT set_config('app.tenant_id', $1, true), pg_backend_pid()`,
		fmt.Sprint(int64(tenant))).Scan(new(string), &pid); err != nil {
		tb.Fatal(err)
	}
	return tx, pid
}

// lockWait bounds WaitBlockedBy, and every wait for a lock of a test's connections (their
// lock_timeout): a statement that waits for a transaction the test holds open fails instead of
// hanging the test.
const lockWait = 30 * time.Second

// The pauses between WaitBlockedBy's polls: the first is short, as a waiter usually blocks within
// a millisecond or two, and they double up to the last, which bounds the polls of a slow waiter
// (at most lockWait / lastPoll + 6 of them) instead of spinning on the server.
const (
	firstPoll = time.Millisecond
	lastPoll  = 50 * time.Millisecond
)

// WaitBlockedBy returns when n backends wait for a lock the transaction of pid holds, directly or
// queued behind another such waiter: it fails the test if done delivers first (a waiter did not
// wait: it would have committed beside the holder) or lockWait passes. Waiting is polling the
// server's own record of who blocks whom, there being nothing to wait on from the client; between
// polls it waits on done.
func WaitBlockedBy[T any](tb testing.TB, db *sql.DB, pid, n int, done <-chan T) {
	tb.Helper()
	pollUntil(tb, "a blocked transaction", done, func(ctx context.Context) (bool, error) {
		var blocked int
		err := db.QueryRowContext(ctx, `WITH RECURSIVE waiting(pid) AS (
				SELECT a.pid FROM pg_stat_activity a WHERE $1 = ANY(pg_blocking_pids(a.pid))
				UNION
				SELECT a.pid FROM pg_stat_activity a JOIN waiting w
					ON w.pid = ANY(pg_blocking_pids(a.pid)))
			SELECT count(*) FROM waiting`, pid).Scan(&blocked)
		return blocked >= n, err
	})
}

// WaitBlockedOn returns when the backend waiter waits for a lock the backend holder holds: it
// fails the test as WaitBlockedBy does.
func WaitBlockedOn[T any](tb testing.TB, db *sql.DB, waiter, holder int, done <-chan T) {
	tb.Helper()
	pollUntil(tb, "a blocked backend", done, func(ctx context.Context) (bool, error) {
		var blocked bool
		err := db.QueryRowContext(ctx, `SELECT $2::int = ANY(pg_blocking_pids($1))`, waiter,
			holder).Scan(&blocked)
		return blocked, err
	})
}

// Deadlocks is the number of deadlocks the server has detected in the database: on a database of
// the test's own (Fresh), the test's. The application's Write runs a transaction that a deadlock
// ended again, which hides the deadlock from its caller, so a test that claims there is none
// counts them here. A backend adds its deadlocks to the count when it exits (and, idle, at most a
// second after the last time): Deadlocks first waits until no backend of role is connected to the
// database, so the test closes the pools of role first.
func (d *DB) Deadlocks(tb testing.TB, role string) int64 {
	tb.Helper()
	pollUntil[struct{}](tb, "the backends of "+role+" to exit", nil,
		func(ctx context.Context) (bool, error) {
			var connected int
			err := d.admin.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = $1 AND usename = $2`, d.Name, role).Scan(&connected)
			return connected == 0, err
		})
	var n int64
	if err := d.admin.QueryRow(`SELECT deadlocks FROM pg_stat_database WHERE datname = $1`,
		d.Name).Scan(&n); err != nil {
		tb.Fatal(err)
	}
	return n
}

// pollUntil polls ready, with pauses that double from firstPoll to lastPoll, until it is true: it
// fails the test when ready fails, when lockWait passes, or when done delivers first (nil: never).
func pollUntil[T any](tb testing.TB, what string, done <-chan T,
	ready func(context.Context) (bool, error)) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), lockWait)
	defer cancel()
	for pause := firstPoll; ; pause = min(2*pause, lastPoll) {
		ok, err := ready(ctx)
		if err != nil {
			tb.Fatalf("waiting for %s: %v", what, err)
		}
		if ok {
			return
		}
		select {
		case v := <-done:
			tb.Fatalf("waiting for %s: the waiter returned without waiting (%v)", what, v)
		case <-time.After(pause):
		}
	}
}
