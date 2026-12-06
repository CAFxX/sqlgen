package testpg

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

// Race runs first's operations in a transaction that stays open (open makes a pipeline of the
// module's generated package over it and returns its Runtime and its Flush), then second's in
// the application's own transaction, which must wait for the first; the first is committed then,
// and Race returns what became of the second. The outcome of the first is read from its futures
// by the caller.
func Race(tb testing.TB, pool *sql.DB, app *platform.DB, tenant platform.TenantID,
	open func(tx *sql.Tx) (*runtime.Pipeline, func() error),
	first, second func(*runtime.Pipeline)) error {
	tb.Helper()
	tx, pid := BeginScoped(tb, pool, tenant, nil)
	pl, flush := open(tx)
	first(pl)
	if err := flush(); err != nil {
		tb.Fatalf("the first transaction: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- app.Write(context.Background(), tenant, func(p *runtime.Pipeline) error {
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
	ctx, cancel := context.WithTimeout(context.Background(), lockWait)
	defer cancel()
	for pause := firstPoll; ; pause = min(2*pause, lastPoll) {
		var blocked int
		if err := db.QueryRowContext(ctx, `WITH RECURSIVE waiting(pid) AS (
				SELECT a.pid FROM pg_stat_activity a WHERE $1 = ANY(pg_blocking_pids(a.pid))
				UNION
				SELECT a.pid FROM pg_stat_activity a JOIN waiting w
					ON w.pid = ANY(pg_blocking_pids(a.pid)))
			SELECT count(*) FROM waiting`, pid).Scan(&blocked); err != nil {
			tb.Fatalf("waiting for a blocked transaction: %v", err)
		}
		if blocked >= n {
			return
		}
		select {
		case v := <-done:
			tb.Fatalf("a transaction did not wait for the first (it returned %v)", v)
		case <-time.After(pause):
		}
	}
}
