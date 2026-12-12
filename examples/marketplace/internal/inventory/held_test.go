package inventory_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory/internal/inventorydb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// open is a pipeline of the module's generated package over the transaction, and its Flush.

// one is the count of lines of a holder of one.
var one = sqlgen.Val(int64(1))

func (w *world) open(tx *sql.Tx) (*sqlgen.Pipeline, func() error) {
	pl := inventorydb.New(w.app.SQL()).WithTx(tx).Pipeline(context.Background())
	return pl.Runtime(), pl.Flush
}

// race runs first's operations in a transaction that stays open, then second's in another one,
// which must wait for the first: the first is committed then, and race returns what became of the
// second (see testpg.Race).
func (w *world) race(t *testing.T, first, second func(inventory.Ops)) error {
	t.Helper()
	return testpg.Race(t, w.app.SQL(), w.app, w.tenant, w.open,
		func(p *sqlgen.Pipeline) { first(inventory.In(p, w.tenant)) },
		func(p *sqlgen.Pipeline) { second(inventory.In(p, w.tenant)) })
}

// Rules that only the module's statements keep, against a writer held between its statements and
// its commit: the second must wait for the first (it takes the same locks), and then see what the
// first did. The held transaction is what makes each outcome certain; the same races run unheld in
// race_test.go.
func TestWritesTakeTurnsWithTheWriteInFlight(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.receive(t, w.line(0, 0, 5), w.line(1, 0, 1))
	soon := w.soon()
	reserve := func(h string, ls ...inventory.Line) func(inventory.Ops) {
		return func(o inventory.Ops) { o.Reserve(holder(t, h), soon, given(t, ls...)) }
	}

	t.Run("the last unit goes to the first", func(t *testing.T) {
		err := w.race(t, reserve("first", w.line(1, 0, 1)), reserve("second", w.line(1, 0, 1)))
		if refusal(err) != inventory.OutOfStock {
			t.Fatalf("the second: %v", err)
		}
		if got := w.stock(t, w.variants[1])[0]; got.Reserved != 1 {
			t.Fatalf("%d promised, want 1", got.Reserved)
		}
	})
	t.Run("what is promised cannot be adjusted away", func(t *testing.T) {
		// 5 on the shelf, 3 promised by the first: taking 3 off the shelf leaves 2
		err := w.race(t, reserve("holder", w.line(0, 0, 3)), func(o inventory.Ops) {
			get(o.Adjust(w.variants[0], w.sellers[0], -3, w.ref("count")))(t)
		})
		if refusal(err) != inventory.AdjustRefused {
			t.Fatalf("the adjustment: %v", err)
		}
		if got := w.stock(t, w.variants[0])[0]; got.OnHand != 5 || got.Reserved != 3 {
			t.Fatalf("stock %+v, want 5 on the shelf and 3 promised", got)
		}
	})
	t.Run("a hold is shipped once", func(t *testing.T) {
		if err := w.reserve("cart", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		var released *sqlgen.SliceFuture[inventory.Settled]
		of := holder(t, "cart").Query()
		err := w.race(t, func(o inventory.Ops) { get(o.Commit(of, w.sellers[0]))(t) },
			func(o inventory.Ops) { released = o.Release(of, inventory.EverySeller) })
		if err != nil {
			t.Fatalf("the release: %v", err)
		}
		if got := get(released.Get())(t); len(got) != 0 {
			t.Fatalf("released %d holds that the shipment ended", len(got))
		}
		if n := w.count(t, "cart", "committed"); n != 1 {
			t.Fatalf("%d committed", n)
		}
	})
	t.Run("a shipment waits for the delivery in flight", func(t *testing.T) {
		w := newWorld(t, 1) // a backorder: 1 on the shelf, 2 promised
		w.receive(t, w.line(0, 0, 1))
		if err := w.backorder(t, w.variants[0], w.sellers[0], 1); err != nil {
			t.Fatal(err)
		}
		if err := w.reserve("backordered", soon, w.line(0, 0, 2)); err != nil {
			t.Fatal(err)
		}
		delivery := lines(t, w.line(0, 0, 1))
		err := w.race(t, func(o inventory.Ops) { get(o.Receive(delivery, w.ref("delivery")))(t) },
			func(o inventory.Ops) {
				get(o.Commit(holder(t, "backordered").Query(), w.sellers[0]))(t)
			})
		if err != nil {
			t.Fatalf("the shipment: %v", err)
		}
	})
	t.Run("a hold is not shipped after it was given back", func(t *testing.T) {
		if err := w.reserve("cart-2", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		of := holder(t, "cart-2").Query()
		err := w.race(t, func(o inventory.Ops) { o.Release(of, inventory.EverySeller) },
			func(o inventory.Ops) { get(o.Commit(holder(t, "cart-2").Query(), w.sellers[0]))(t) })
		if refusal(err) != inventory.NothingToCommit {
			t.Fatalf("the shipment: %v", err)
		}
	})
	t.Run("a confirmation and a release take turns", func(t *testing.T) {
		if err := w.reserve("ordered", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		err := w.race(t, func(o inventory.Ops) { o.Confirm(holder(t, "ordered").Query(), one) },
			func(o inventory.Ops) {
				o.Release(holder(t, "ordered").Query(), inventory.EverySeller)
			})
		if err != nil || w.count(t, "ordered", "released") != 1 {
			t.Fatalf("the release after the confirmation: %v", err)
		}
		if err := w.reserve("given up", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		of := holder(t, "given up").Query()
		err = w.race(t, func(o inventory.Ops) { o.Release(of, inventory.EverySeller) },
			func(o inventory.Ops) { o.Confirm(holder(t, "given up").Query(), one) })
		if refusal(err) != inventory.NothingToConfirm {
			t.Fatalf("the confirmation after the release: %v", err)
		}
	})
	t.Run("a sweep finds the hold that a reservation ended", func(t *testing.T) {
		if err := w.reserve("lapsed", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		w.age(t, "lapsed")
		var swept *sqlgen.SliceFuture[inventory.Settled]
		err := w.race(t, reserve("taker", w.line(0, 0, 1)),
			func(o inventory.Ops) { swept = o.ExpireDue(inventory.MaxPage) })
		if err != nil {
			t.Fatalf("the sweep: %v", err)
		}
		if got := get(swept.Get())(t); len(got) != 0 {
			t.Fatalf("swept %d holds that the reservation ended", len(got))
		}
		if n := w.count(t, "lapsed", "expired"); n != 1 {
			t.Fatalf("%d expired", n)
		}
	})
	w.reconciled(t)
}

// hold begins a transaction of the tenant on the application's pool (with no retry, unlike the
// application's) and returns it with its backend's pid and a function that runs operations in it
// and commits it, when asked to, or rolls it back when they fail (releasing what it locked).
func (w *world) hold(t *testing.T) (tx *sql.Tx, pid int,
	run func(queue func(inventory.Ops), commit bool) error) {
	t.Helper()
	tx, pid = testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil)
	return tx, pid, func(queue func(inventory.Ops), commit bool) error {
		p, flush := w.open(tx)
		queue(inventory.In(p, w.tenant))
		if err := flush(); err != nil {
			return errors.Join(err, tx.Rollback())
		}
		if !commit {
			return nil
		}
		return tx.Commit()
	}
}

// The ledger of an item lists its movements in the order they changed it: a write that waited for
// the item comes after all that the writer it waited for did, even what that writer did while it
// waited (each write locks its items before it records a movement).
func TestTheLedgerOfAnItemIsInTheOrderOfItsChanges(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 5))
	_, pid, run := w.hold(t)
	if err := run(func(o inventory.Ops) {
		o.Reserve(holder(t, "first"), w.soon(), given(t, w.line(0, 0, 1)))
	}, false); err != nil {
		t.Fatal(err)
	}
	delivery, ref := lines(t, w.line(0, 0, 2)), w.ref("delivery")
	done := make(chan error, 1)
	go func() {
		var queued error
		err := w.write(func(o inventory.Ops) { _, queued = o.Receive(delivery, ref) })
		done <- errors.Join(queued, err)
	}()
	testpg.WaitBlockedBy(t, w.app.SQL(), pid, 1, done)
	if err := run(func(o inventory.Ops) {
		get(o.Adjust(w.variants[0], w.sellers[0], 1, w.ref("count")))(t)
	}, true); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the receipt: %v", err)
	}
	var kinds []string
	rows, err := w.shop.DB().Query(`SELECT kind FROM inventory.stock_movements
		WHERE tenant_id = $1 ORDER BY id`, int64(w.tenant))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, k)
	}
	if want := []string{"receipt", "reserve", "adjustment", "receipt"}; !slices.Equal(kinds,
		want) {
		t.Fatalf("the ledger is %v, want %v", kinds, want)
	}
}

// A sweep settles only reservations on items it locked: one that waited for another sweep, which
// ended what it had picked, does not go on to the next due reservations (whose items it never
// locked, and would lock out of order): a reservation waiting for those items while holding a
// lower one would wait for it in a circle.
func TestASweepSettlesOnlyWhatItLocked(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.receive(t, w.line(0, 0, 10), w.line(1, 0, 10)) // item A, the lower id, then B
	for h, l := range map[string]inventory.Line{"on-b": w.line(1, 0, 1), "on-a": w.line(0, 0, 1)} {
		if err := w.reserve(h, w.soon(), l); err != nil {
			t.Fatal(err)
		}
	}
	// B's hold is due first
	w.ageBy(t, map[string]time.Duration{"on-b": 2 * time.Hour, "on-a": time.Hour})
	first, pid, run := w.hold(t)
	if err := run(func(o inventory.Ops) { o.ExpireDue(1) }, false); err != nil { // locks B
		t.Fatal(err)
	}
	_, _, sweep := w.hold(t)
	_, _, reserve := w.hold(t)
	both, h := lines(t, w.line(0, 0, 1), w.line(1, 0, 1)), holder(t, "both")
	soon := w.soon()
	done := make(chan error, 2)
	var swept *sqlgen.SliceFuture[inventory.Settled]
	go func() { // waits for B
		done <- sweep(func(o inventory.Ops) { swept = o.ExpireDue(1) }, true)
	}()
	testpg.WaitBlockedBy(t, w.app.SQL(), pid, 1, done)
	go func() { // locks A, waits for B
		done <- reserve(func(o inventory.Ops) { o.Reserve(h, soon, inventory.Given(both)) }, true)
	}()
	testpg.WaitBlockedBy(t, w.app.SQL(), pid, 2, done)
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatalf("a sweep and a reservation: %v", err)
		}
	}
	if got := get(swept.Get())(t); len(got) != 0 {
		t.Fatalf("the second sweep settled %d reservations", len(got))
	}
	w.reconciled(t)
}

// A hold is made, and runs out, by the database's clock when the statement runs, not when its
// transaction began: a transaction that began before a hold ran out cannot ship it after, and a
// sweep in it finds it due (and records the end when it is made), as does a reservation of its
// units; and a hold lasts for its life from when its statement runs.
func TestHoldsAreTimedWhenTheStatementRuns(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 5))
	cart := holder(t, "cart")
	// begin opens a transaction, and makes the cart's hold run out just after it began (before
	// what it runs)
	begin := func() (run func(func(inventory.Ops), bool) error, began time.Time) {
		t.Helper()
		tx, _, run := w.hold(t)
		if err := tx.QueryRow(`SELECT now()`).Scan(&began); err != nil {
			t.Fatal(err)
		}
		w.asOwner(t, func(exec func(string, ...any)) {
			exec(`UPDATE inventory.reservations SET expires_at = $2 WHERE tenant_id = $1
				AND holder = 'cart' AND status = 'active'`, int64(w.tenant),
				began.Add(time.Microsecond))
		})
		return run, began
	}
	if err := w.reserve("cart", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	run, _ := begin()
	ship := func(o inventory.Ops) { get(o.Commit(cart.Query(), w.sellers[0]))(t) }
	if err := run(ship, false); refusal(err) != inventory.NothingToCommit {
		t.Errorf("the shipment of a hold that ran out: %v", err)
	}
	run, began := begin()
	var swept *sqlgen.SliceFuture[inventory.Settled]
	if err := run(func(o inventory.Ops) { swept = o.ExpireDue(1) }, true); err != nil {
		t.Fatal(err)
	}
	if got := get(swept.Get())(t); len(got) != 1 {
		t.Errorf("the sweep expired %d holds that ran out, want 1", len(got))
	}
	if settled := w.settledAt(t, "cart"); !settled.After(began) {
		t.Errorf("a hold settled at %v by a transaction that began at %v", settled, began)
	}
	run, began = begin()
	if err := run(func(o inventory.Ops) {
		get(o.Reserve(holder(t, "late"), time.Hour, given(t, w.line(0, 0, 1))))(t)
	}, true); err != nil {
		t.Fatal(err)
	}
	var made, expires time.Time
	if err := w.shop.DB().QueryRow(`SELECT created_at, expires_at FROM inventory.reservations
		WHERE tenant_id = $1 AND holder = 'late'`, int64(w.tenant)).Scan(&made,
		&expires); err != nil {
		t.Fatal(err)
	}
	if !made.After(began) || expires.Sub(made) != time.Hour {
		t.Errorf("a hold for an hour made at %v, expiring at %v, by a transaction that began "+
			"at %v", made, expires, began)
	}
	if _, err := w.settle(t, "late", false, 0); err != nil {
		t.Fatal(err)
	}
	// a reservation ends the holds that ran out on its items first: all five units are free
	if err := w.reserve("cart", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	run, _ = begin()
	if err := run(func(o inventory.Ops) {
		o.Reserve(holder(t, "all"), w.soon(), given(t, w.line(0, 0, 5)))
	}, false); err != nil {
		t.Errorf("a reservation of the units of a hold that ran out: %v", err)
	}
}

// settledAt is when the holder's expired hold was settled (the holder has one).
func (w *world) settledAt(t *testing.T, holder string) (at time.Time) {
	t.Helper()
	tx, err := w.owner(t).Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`SELECT set_config('app.tenant_id', $1, true)`,
		fmt.Sprint(int64(w.tenant))); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT settled_at FROM inventory.reservations WHERE tenant_id = $1
		AND holder = $2 AND status = 'expired'`, int64(w.tenant), holder).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

// A receipt locks its items in the order of their ids (LockItems) before it writes them: its
// UPDATE alone would lock them in the order its plan reads them, which for a hash join over a
// sequential scan is the heap's. In a database of its own, where the two items share the first
// page, item a (the lower id) is adjusted, so that its live version follows b's in the page; a
// transaction holds a's lock, a receipt of a and b waits for it, and the holder then locks b.
// Taking the locks in id order, the receipt waits at a holding nothing and the holder goes on;
// otherwise the receipt holds b and waits for a, and the two wait for each other.
func TestAReceiptLocksItsItemsInIdOrder(t *testing.T) {
	t.Parallel()
	w := worldIn(t, testpg.Fresh(t), 2)
	w.receive(t, w.line(0, 0, 5), w.line(1, 0, 5))
	if err := w.adjust(t, w.variants[0], w.sellers[0], 1); err != nil {
		t.Fatal(err)
	}
	var aAfterB bool
	if err := w.shop.DB().QueryRow(`SELECT (SELECT ctid FROM inventory.stock_items
			WHERE tenant_id = $1 AND variant_id = $2) > (SELECT ctid FROM inventory.stock_items
			WHERE tenant_id = $1 AND variant_id = $3)`, int64(w.tenant), w.variants[0],
		w.variants[1]).Scan(&aAfterB); err != nil || !aAfterB {
		t.Fatalf("a does not follow b in the heap: %v", err)
	}
	// lock is what LockItems does to one item, and only that: an UPDATE would leave a version of
	// the item in flight, which the receipt's EnsureItems would wait for before taking any lock
	lock := func(tx *sql.Tx, variant int64) error {
		_, err := tx.Exec(`SELECT id FROM inventory.stock_items WHERE tenant_id = $1
			AND variant_id = $2 FOR UPDATE`, int64(w.tenant), variant)
		return err
	}
	holder, pid := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil)
	if err := lock(holder, w.variants[0]); err != nil {
		t.Fatal(err)
	}
	receipt, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil)
	for _, set := range []string{"enable_nestloop", "enable_mergejoin", "enable_indexscan",
		"enable_bitmapscan"} {
		if _, err := receipt.Exec(`SELECT set_config($1, 'off', true)`, set); err != nil {
			t.Fatal(err)
		}
	}
	both := lines(t, w.line(0, 0, 1), w.line(1, 0, 1))
	ref := w.ref("delivery")
	done := make(chan error, 1)
	go func() {
		p, flush := w.open(receipt)
		_, err := inventory.In(p, w.tenant).Receive(both, ref)
		if err == nil {
			err = flush()
		}
		done <- err
	}()
	testpg.WaitBlockedBy(t, w.app.SQL(), pid, 1, done)
	if err := lock(holder, w.variants[1]); err != nil {
		t.Fatalf("the holder, locking b: %v", err)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the receipt: %v", err)
	}
}

// What follows a lock sees what the writer it waited for committed only when every statement takes
// a new snapshot: the writes that wait refuse any other isolation level, before their first lock.
func TestWritesRefuseSnapshotIsolation(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 5))
	soon := w.soon()
	ops := map[string]func(inventory.Ops){
		"Receive": func(o inventory.Ops) {
			get(o.Receive(lines(t, w.line(0, 0, 1)), w.ref("delivery")))(t)
		},
		"Adjust": func(o inventory.Ops) {
			get(o.Adjust(w.variants[0], w.sellers[0], 1, w.ref("count")))(t)
		},
		"Reserve": func(o inventory.Ops) {
			o.Reserve(holder(t, "h"), soon, given(t, w.line(0, 0, 1)))
		},
		"Release": func(o inventory.Ops) {
			o.Release(holder(t, "h").Query(), inventory.EverySeller)
		},
		"Confirm": func(o inventory.Ops) { o.Confirm(holder(t, "h").Query(), one) },
		"Commit": func(o inventory.Ops) {
			get(o.Commit(holder(t, "h").Query(), w.sellers[0]))(t)
		},
		"ExpireDue": func(o inventory.Ops) { o.ExpireDue(1) },
	}
	for name, op := range ops {
		for level, isolation := range map[string]sql.IsolationLevel{
			"read committed":  sql.LevelReadCommitted,
			"repeatable read": sql.LevelRepeatableRead,
			"serializable":    sql.LevelSerializable,
		} {
			t.Run(name+" under "+level, func(t *testing.T) {
				tx, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant,
					&sql.TxOptions{Isolation: isolation})
				p, flush := w.open(tx)
				op(inventory.In(p, w.tenant))
				err := flush()
				refused := platform.AssertionLabel(err) == inventory.RuleReadCommitted
				if want := isolation != sql.LevelReadCommitted; refused != want {
					t.Errorf("the write: %v", err)
				}
			})
		}
	}
}

// A sweep picks the holds that are due and ends them after it has locked their items: one that was
// confirmed in between stays. (The pick is made here by hand: in a sweep, only time passing between
// the confirmation and the pick makes a confirmed reservation one of the picked.)
func TestAnExpiryDoesNotEndWhatWasConfirmed(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 2))
	for _, h := range []string{"order", "cart"} {
		if err := w.reserve(h, w.soon(), w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	order := inventory.Holder("order").Query()
	if err := w.write(func(o inventory.Ops) { o.Confirm(order, one) }); err != nil {
		t.Fatal(err)
	}
	var ended *sqlgen.SliceFuture[inventory.Settled]
	err := w.app.Write(context.Background(), w.tenant, func(p *sqlgen.Pipeline) error {
		q, tenant := inventorydb.WrapPipeline(p), int64(w.tenant)
		pick := inventorydb.PickHolderQuery(inventory.EverySeller, tenant,
			inventory.Holder("order").Query(), 1)
		ended = q.Settle("expired", tenant, q.LockPicked(pick, tenant).Arg())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := get(ended.Get())(t); len(got) != 0 || w.count(t, "order", "confirmed") != 1 {
		t.Fatalf("ended %v", got)
	}
	// Nor does it stand in a sweep's way: a sweep of one, with the confirmed reservation the
	// oldest, ends the hold that is due.
	w.ageBy(t, map[string]time.Duration{"order": 2 * time.Hour, "cart": time.Hour})
	if got, err := w.expire(t, 1); err != nil || len(got) != 1 ||
		w.count(t, "cart", "expired") != 1 {
		t.Fatalf("swept %v, %v", got, err)
	}
}
