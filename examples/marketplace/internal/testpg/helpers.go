package testpg

import (
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Together runs fn(0) ... fn(n-1) in goroutines that are all ready before any of them starts, and
// returns what each returned.
func Together(n int, fn func(i int) error) []error {
	errs := make([]error, n)
	var ready, done sync.WaitGroup
	gate := make(chan struct{})
	for i := range n {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-gate
			errs[i] = fn(i)
		}()
	}
	ready.Wait()
	close(gate)
	done.Wait()
	return errs
}

// AsOwner runs a statement as the owner of the tables, scoped to the tenant, in a transaction that
// is rolled back and returns what the statement answered: what the owner itself cannot do (its
// triggers and constraints still apply), nobody can.
func (d *DB) AsOwner(tb testing.TB, tenant platform.TenantID, query string, args ...any) error {
	tb.Helper()
	db := d.Open(tb, platform.RoleOwner, false)
	defer db.Close() // one connection at a time: a test calls this many times
	tx, err := db.Begin()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("SELECT set_config('app.tenant_id', $1, true)",
		fmt.Sprint(int64(tenant))); err != nil {
		tb.Fatal(err)
	}
	_, err = tx.Exec(query, args...)
	return err
}

// Stall ages every attempt at the tenant's payments, refunds and payouts by by, through super (a
// superuser's database): as reconciliation sees them, the work on what is not final stopped then.
func Stall(tb testing.TB, super *sql.DB, tenant platform.TenantID, by time.Duration) {
	tb.Helper()
	if _, err := super.Exec(`WITH payments AS (
			UPDATE payments.intents SET attempted_at = attempted_at - $2 * interval '1 microsecond'
			WHERE tenant_id = $1
		), refunds AS (
			UPDATE payments.refunds SET attempted_at = attempted_at - $2 * interval '1 microsecond'
			WHERE tenant_id = $1
		)
		UPDATE ledger.payouts SET attempted_at = attempted_at - $2 * interval '1 microsecond'
		WHERE tenant_id = $1`, int64(tenant), by.Microseconds()); err != nil {
		tb.Fatal(err)
	}
}
