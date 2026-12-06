package sellers_test

import (
	"context"
	"database/sql"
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
		testpg.WaitBlockedBy(t, pool, first.pid, 1, done)
		first.commit()
		return <-done
	}
	published := func(t *testing.T, seller int64) int {
		return publishedCount(t, op, tn.ID, seller)
	}

	t.Run("publish first", func(t *testing.T) {
		seller := tn.Sellers[0]
		listing := pausedListing(t, op, tn.ID, seller)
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
		listing := pausedListing(t, op, tn.ID, seller)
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

// The pair of statements of Suspend (and the one of Publish) rely on seeing what the writer they
// waited for committed, which only READ COMMITTED gives: in a transaction of any other level they
// are refused, whatever the caller did before. Were Suspend not, a transaction that took its
// snapshot before a publication committed would suspend the seller and miss the new listing when
// pausing the seller's: a published listing behind a suspended seller. A refused write leaves the
// seller and its listings as they were.
func TestSuspendAndPublishRefuseSnapshotIsolation(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	pool := d.Open(t, platform.RoleApp, false)
	op := d.Open(t, platform.RoleOperator, false)
	app := d.Platform(t, platform.RoleApp)
	ctx := context.Background()

	levels := []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelRepeatableRead,
		sql.LevelSerializable}
	for _, step := range []struct {
		name string
		do   func(s sellers.Ops, seller, listing int64)
		// after is what the step leaves behind when it ran: the seller's status and how many
		// listings it has published
		after func(before int) (status string, published int)
	}{
		{"Suspend", func(s sellers.Ops, seller, _ int64) { s.Suspend(seller, "isolation") },
			func(int) (string, int) { return sellers.SellerSuspended, 0 }},
		{"Publish", func(s sellers.Ops, _, listing int64) { s.Publish([]int64{listing}) },
			func(before int) (string, int) { return sellers.SellerActive, before + 1 }},
	} {
		t.Run(step.name, func(t *testing.T) {
			t.Parallel()
			tn := d.SeedOne(t)
			for i, level := range levels {
				seller := tn.Sellers[i]
				listing := pausedListing(t, op, tn.ID, seller) // for Publish to put live
				// the caller's transaction takes its snapshot first ...
				tx, _ := testpg.BeginScoped(t, pool, tn.ID, &sql.TxOptions{Isolation: level})
				if err := tx.QueryRow(`SELECT 1 FROM sellers.sellers WHERE tenant_id = $1
					AND id = $2`, int64(tn.ID), seller).Scan(new(int)); err != nil {
					t.Fatal(err)
				}
				// ... a publication commits meanwhile (what Suspend must then pause) ...
				if step.name == "Suspend" {
					if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
						sellers.In(p, tn.ID).Publish([]int64{listing})
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				before := publishedCount(t, op, tn.ID, seller)
				// ... and the caller then runs the step in it.
				pl := sellersdb.New(pool).WithTx(tx).Pipeline(ctx)
				step.do(sellers.In(pl.Runtime(), tn.ID), seller, listing)
				err := pl.Flush()
				refused := platform.AssertionLabel(err) == sellers.RuleReadCommitted
				if want := level != sql.LevelReadCommitted; refused != want {
					t.Fatalf("at %v: %v: refused for the isolation level = %v, want %v", level, err,
						refused, want)
				}
				wantStatus, wantPublished := sellers.SellerActive, before
				if err == nil {
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
					wantStatus, wantPublished = step.after(before)
				}
				status := sellerStatus(t, op, tn.ID, seller)
				if n := publishedCount(t, op, tn.ID, seller); status != wantStatus ||
					n != wantPublished {
					t.Errorf("at %v: seller %s with %d published listing(s), want %s with %d",
						level, status, n, wantStatus, wantPublished)
				}
			}
		})
	}
}
