package inventory_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory/internal/inventorydb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// open is a pipeline of the module's generated package over the transaction, and its Flush.
func (w *world) open(tx *sql.Tx) (*runtime.Pipeline, func() error) {
	pl := inventorydb.New(w.app.SQL()).WithTx(tx).Pipeline(context.Background())
	return pl.Runtime(), pl.Flush
}

// race runs first's operations in a transaction that stays open, then second's in another one,
// which must wait for the first: the first is committed then, and race returns what became of the
// second (see testpg.Race).
func (w *world) race(t *testing.T, first, second func(inventory.Ops)) error {
	t.Helper()
	return testpg.Race(t, w.app.SQL(), w.app, w.tenant, w.open,
		func(p *runtime.Pipeline) { first(inventory.In(p, w.tenant)) },
		func(p *runtime.Pipeline) { second(inventory.In(p, w.tenant)) })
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
		return func(o inventory.Ops) { o.Reserve(holder(t, h), soon, lines(t, ls...)) }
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
		var released *runtime.SliceFuture[inventory.Settled]
		err := w.race(t, func(o inventory.Ops) { get(o.Commit(holder(t, "cart"), 1))(t) },
			func(o inventory.Ops) { released = o.Release(holder(t, "cart")) })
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
	t.Run("a hold is not shipped after it was given back", func(t *testing.T) {
		if err := w.reserve("cart-2", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		err := w.race(t, func(o inventory.Ops) { o.Release(holder(t, "cart-2")) },
			func(o inventory.Ops) { get(o.Commit(holder(t, "cart-2"), 1))(t) })
		if refusal(err) != inventory.NothingToCommit {
			t.Fatalf("the shipment: %v", err)
		}
	})
	t.Run("a sweep finds the hold that a reservation ended", func(t *testing.T) {
		if err := w.reserve("lapsed", soon, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
		w.age(t, "lapsed")
		var swept *runtime.SliceFuture[inventory.Settled]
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
			o.Reserve(holder(t, "h"), soon, lines(t, w.line(0, 0, 1)))
		},
		"Release":   func(o inventory.Ops) { o.Release(holder(t, "h")) },
		"Commit":    func(o inventory.Ops) { get(o.Commit(holder(t, "h"), 1))(t) },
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
