package inventory_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// tally counts the winners of a race; the losers must have been refused for a reason the rules
// know, never failed (a deadlock or a serialization failure is a bug).
func tally(t *testing.T, errs []error, loses ...inventory.Refusal) (wins int) {
	t.Helper()
	for _, err := range errs {
		switch {
		case err == nil:
			wins++
		case !slices.Contains(loses, refusal(err)):
			t.Errorf("a loser failed with %v (SQLSTATE %s), want one of %v", err,
				platform.SQLState(err), loses)
		}
	}
	return wins
}

// Of any number of buyers racing for the last unit, exactly one gets it; for the last k, exactly k.
func TestTheLastUnitsGoToExactlyAsManyBuyersAsThereAreUnits(t *testing.T) {
	t.Parallel()
	for _, units := range []int64{1, 2, 7} {
		t.Run(fmt.Sprint(units, " units"), func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, 1)
			w.receive(t, w.line(0, 0, units))
			errs := testpg.Together(24, func(i int) error {
				return w.reserve(fmt.Sprint("buyer-", i), w.soon(), w.line(0, 0, 1))
			})
			if wins := tally(t, errs, inventory.OutOfStock); int64(wins) != units {
				t.Fatalf("%d of 24 buyers got one of %d units", wins, units)
			}
			if st := w.stock(t, w.variants[0])[0]; st.Reserved != units || st.OnHand != units {
				t.Fatalf("%+v", st)
			}
			w.reconciled(t)
		})
	}
}

// Buyers that reserve several items together, in any order, take turns and never deadlock (the
// server detects none: a retry would hide one): with 10 units of each of two items, buyers of
// 1 + 2 units win exactly 5 times, and the stock is conserved.
func TestReservationsOfSeveralItemsNeverDeadlock(t *testing.T) {
	t.Parallel()
	w := worldIn(t, testpg.Fresh(t), 2) // a database of its own: it counts its deadlocks alone
	// create the items in the opposite order of their variants, so that the id order of the stock
	// items is not the order the lines come in
	w.receive(t, w.line(1, 0, 10))
	w.receive(t, w.line(0, 0, 10))
	errs := testpg.Together(30, func(i int) error {
		ls := []inventory.Line{w.line(0, 0, 1), w.line(1, 0, 2)}
		if i%2 == 1 {
			ls = []inventory.Line{w.line(1, 0, 2), w.line(0, 0, 1)}
		}
		return w.reserve(fmt.Sprint("buyer-", i), w.soon(), ls...)
	})
	if wins := tally(t, errs, inventory.OutOfStock); wins != 5 {
		t.Fatalf("%d buyers won, want 5", wins)
	}
	for i, want := range []int64{5, 10} {
		if st := w.stock(t, w.variants[i])[0]; st.Reserved != want {
			t.Fatalf("variant %d: %+v, want %d promised", i, st, want)
		}
	}
	w.reconciled(t)
	w.app.SQL().Close()
	if n := w.d.Deadlocks(t, platform.RoleApp); n > 0 {
		t.Errorf("%d deadlocks detected by the server", n)
	}
}

// Reserving, releasing, shipping, expiring, receiving and counting all at once, over the same few
// items: no operation fails other than by a refusal of the rules, and when it is over the ledger
// replays to the balances.
func TestConcurrentOperationsConserveTheStock(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 3)
	for i := range 3 {
		w.receive(t, w.line(i, 0, 6), w.line(i, 1, 6))
	}
	all := []inventory.Refusal{inventory.OutOfStock, inventory.AlreadyHeld,
		inventory.NothingToCommit, inventory.AdjustRefused, inventory.BackorderRefused}
	errs := testpg.Together(16, func(i int) error {
		r := rand.New(rand.NewPCG(uint64(i), 1))
		h := fmt.Sprint("buyer-", i%6)
		op, err := "", error(nil)
		switch r.IntN(6) {
		case 0, 1:
			op, err = "reserve", w.reserve(h, w.soon(), w.line(r.IntN(3), r.IntN(2), 1+r.Int64N(3)),
				w.line(r.IntN(3), r.IntN(2), 1+r.Int64N(3)))
		case 2:
			op = "release"
			_, err = w.settle(t, h, false, 0)
		case 3:
			op = "commit"
			_, err = w.settle(t, h, true, w.sellers[r.IntN(len(w.sellers))])
		case 4:
			op = "expire"
			_, err = w.expire(t, 10)
		default:
			delta := r.Int64N(4) - 2 // -2, -1, 0 or 1 ...
			if delta >= 0 {
				delta++ // ... but never 0: -2, -1, 1, 2
			}
			op, err = "adjust", w.write(func(o inventory.Ops) {
				get(o.Adjust(w.variants[r.IntN(3)], w.sellers[r.IntN(2)], delta, "count"))(t)
			})
		}
		if err != nil && !slices.Contains(all, refusal(err)) {
			return fmt.Errorf("%s: %w", op, err)
		}
		return nil
	})
	tally(t, errs)
	if n := w.reconciled(t); n != 6 {
		t.Fatalf("%d stock items", n)
	}
	items, res := w.state(t)
	var promised int64
	for _, r := range res {
		if r.status == "active" {
			promised += r.qty
		}
	}
	var sum int64
	for _, it := range items {
		sum += it.reserved
		if it.onHand < 0 || it.reserved < 0 || it.reserved > it.onHand+it.limit {
			t.Fatalf("an unsound item: %+v", it)
		}
	}
	if sum != promised {
		t.Fatalf("%d promised on the items, %d in active reservations", sum, promised)
	}
}

// Regression: reserving while the shelf is counted up and down. A reservation that compared the
// room against the values its locking CTE returned, instead of the row it updates, could promise a
// unit the shelf no longer had once a count committed while it waited for the lock (the backorder
// CHECK refused the row; the statement must refuse the line instead).
func TestReservingWhileTheShelfIsCounted(t *testing.T) {
	t.Parallel()
	const rounds = 6
	w := newWorld(t, rounds) // a variant per round
	for round := range rounds {
		w.receive(t, w.line(round, 0, 6))
		errs := testpg.Together(24, func(i int) error {
			if i%2 == 0 {
				return w.reserve(fmt.Sprint("buyer-", round, "-", i), w.soon(), w.line(round, 0, 1))
			}
			delta := int64(1 - 2*(i/2%2)) // +1, -1, +1, ...
			return w.adjust(t, w.variants[round], w.sellers[0], delta)
		})
		tally(t, errs, inventory.OutOfStock, inventory.AdjustRefused)
	}
	w.reconciled(t)
}

// A hold that ran out of time is given back by whoever gets to it first (its holder, the sweep, or
// the next buyer of the item) and by exactly one of them, and it ships for nobody: of any number of
// transactions racing for one, one movement ends it and the ledger replays to the balance.
func TestSettlingRacesTheHold(t *testing.T) {
	t.Parallel()
	const rounds = 4
	w := newWorld(t, rounds)
	for round := range rounds {
		w.receive(t, w.line(round, 0, 3))
		h := fmt.Sprint("racer-", round)
		if err := w.reserve(h, w.soon(), w.line(round, 0, 3)); err != nil {
			t.Fatal(err)
		}
		w.age(t, h)
		errs := testpg.Together(12, func(i int) error {
			switch i % 4 {
			case 0:
				_, err := w.settle(t, h, true, w.sellers[0])
				return err
			case 1:
				_, err := w.settle(t, h, false, 0)
				return err
			case 2:
				_, err := w.expire(t, 10)
				return err
			}
			return w.reserve(fmt.Sprint("buyer-", round, "-", i), w.soon(), w.line(round, 0, 1))
		})
		tally(t, errs, inventory.NothingToCommit, inventory.OutOfStock, inventory.AlreadyHeld)
		var ended int
		if err := w.shop.DB().QueryRow(`SELECT count(*) FROM inventory.stock_movements m
			JOIN inventory.reservations r ON r.tenant_id = m.tenant_id AND r.id = m.reservation_id
			WHERE m.tenant_id = $1 AND r.holder = $2 AND m.kind IN ('ship', 'release', 'expire')`,
			int64(w.tenant), h).Scan(&ended); err != nil {
			t.Fatal(err)
		}
		if ended != 1 {
			t.Fatalf("round %d: %d movements ended the hold, want 1", round, ended)
		}
	}
	w.reconciled(t)
}
