package testpg

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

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

// lockWait bounds WaitBlockedBy.
const lockWait = 30 * time.Second

// WaitBlockedBy returns when some backend waits for a lock the transaction of pid holds: it fails
// the test if done delivers first (the other side did not wait: it would have committed beside the
// holder) or lockWait passes. Waiting is polling the server's own record of who blocks whom, there
// being nothing to wait on from the client.
func WaitBlockedBy[T any](tb testing.TB, db *sql.DB, pid int, done <-chan T) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), lockWait)
	defer cancel()
	for {
		select {
		case v := <-done:
			tb.Fatalf("the second transaction did not wait for the first (it returned %v)", v)
		default:
		}
		var blocked bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`,
			pid).Scan(&blocked); err != nil {
			tb.Fatalf("waiting for a blocked transaction: %v", err)
		}
		if blocked {
			return
		}
	}
}
