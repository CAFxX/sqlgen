package sellers_test

import (
	"context"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers/internal/sellersdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// Publishing a listing and suspending its seller are each legal against the committed state, and
// together they are not. The first transaction here is held open between the module's operations
// (the pipeline of the module's own generated package, over a transaction of the test's) so that
// the second one meets it in the middle:
//   - publish first: Publish holds the seller row, so the suspension waits, then sees the published
//     listing and pauses it. Were the row only read, both would commit (write skew) and leave a
//     published listing behind a suspended seller.
//   - suspend first: the publication waits for the suspension, then sees the seller suspended and
//     publishes nothing.
func TestPublishAndSuspendRaceCannotLeaveAPublishedListingBehind(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	pool := d.Open(t, platform.RoleApp, false)
	op := d.Open(t, platform.RoleOperator, false)
	app := d.Platform(t, platform.RoleApp)
	ctx := context.Background()

	// held runs fn's operations in a transaction the test keeps open: it returns the transaction's
	// backend pid and what ends it.
	type held struct {
		pid    int
		commit func()
	}
	hold := func(t *testing.T, fn func(sellers.Ops)) held {
		tx, pid := testpg.BeginScoped(t, pool, tn.ID, nil)
		pl := sellersdb.New(pool).WithTx(tx).Pipeline(ctx)
		fn(sellers.In(pl.Runtime(), tn.ID))
		if err := pl.Flush(); err != nil {
			t.Fatal(err)
		}
		return held{pid, func() {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}}
	}
	// race holds fn1's transaction while fn2's runs (and must wait for it), then lets the first go
	// and returns the outcome of the second.
	race := func(t *testing.T, fn1 func(sellers.Ops), fn2 func(p *runtime.Pipeline) error) error {
		first := hold(t, fn1)
		done := make(chan error, 1)
		go func() { done <- app.Write(ctx, tn.ID, fn2) }()
		testpg.WaitBlockedBy(t, pool, first.pid, done)
		first.commit()
		return <-done
	}
	// a paused listing of a seller, and the number of published ones that seller has
	pausedListing := func(t *testing.T, seller int64) (listing int64) {
		if err := op.QueryRow(
			`UPDATE sellers.listings SET state = 'paused' WHERE tenant_id = $1 AND id = (
				SELECT id FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
				AND state = 'published' ORDER BY id LIMIT 1) RETURNING id`,
			int64(tn.ID), seller).Scan(&listing); err != nil {
			t.Fatal(err)
		}
		return listing
	}
	published := func(t *testing.T, seller int64) int {
		return publishedCount(t, op, tn.ID, seller)
	}

	t.Run("publish first", func(t *testing.T) {
		seller := tn.Sellers[0]
		listing := pausedListing(t, seller)
		var suspension *sellers.Suspension
		err := race(t,
			func(s sellers.Ops) { s.Publish([]int64{listing}) },
			func(p *runtime.Pipeline) error {
				suspension = sellers.In(p, tn.ID).Suspend(seller, "race")
				return nil
			})
		if err != nil {
			t.Fatalf("the suspension after the publication: %v", err)
		}
		if n, err := suspension.Paused(); err != nil || n == 0 {
			t.Fatalf("paused %d listings (%v), want the one the publication made live too", n, err)
		}
		if n := published(t, seller); n != 0 {
			t.Fatalf("%d published listings behind a suspended seller", n)
		}
	})

	t.Run("suspend first", func(t *testing.T) {
		seller := tn.Sellers[1]
		listing := pausedListing(t, seller)
		var live *runtime.SliceFuture[sellers.PublishedListing]
		err := race(t,
			func(s sellers.Ops) { s.Suspend(seller, "race") },
			func(p *runtime.Pipeline) error {
				live = sellers.In(p, tn.ID).Publish([]int64{listing})
				return nil
			})
		if err != nil {
			t.Fatal(err)
		}
		if got := ok(t, live.Get); len(got) != 0 {
			t.Fatalf("published %v behind a seller suspended meanwhile", got)
		}
		if n := published(t, seller); n != 0 {
			t.Fatalf("%d published listings behind a suspended seller", n)
		}
	})
}
