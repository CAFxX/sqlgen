package inventory_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// ---- Expiry ----

// statusOf is the status of every reservation, by holder (the tests that use it give a holder one
// reservation).
func (w *world) statusOf(t *testing.T) map[string]string {
	t.Helper()
	_, res := w.state(t)
	out := map[string]string{}
	for _, r := range res {
		out[r.holder] = r.status
	}
	return out
}

// reservedOf is the units promised of the variant.
func (w *world) reservedOf(t *testing.T, variant int) int64 {
	t.Helper()
	return w.stock(t, w.variants[variant])[0].Reserved
}

// Reservations expire in the future, within a month; once a hold has run out of time the sweep
// gives it back, the earliest first, a page at a time, by the database's clock.
func TestExpiry(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 10))
	now := time.Now().UTC().Truncate(time.Second)
	for name, at := range map[string]time.Time{"in the past": now.Add(-time.Hour),
		"too far":                 now.Add(inventory.MaxReservationLife + time.Hour),
		"just beyond the longest": now.Add(inventory.MaxReservationLife + 5*time.Second)} {
		if err := w.reserve("h", at, w.line(0, 0, 1)); refusal(err) != inventory.BadExpiry {
			t.Errorf("a reservation expiring %s: %v", name, err)
		}
	}
	longest := now.Add(inventory.MaxReservationLife - time.Minute)
	if err := w.reserve("h", longest, w.line(0, 0, 1)); err != nil {
		t.Fatalf("a reservation for just under the longest life: %v", err)
	}
	holders := []string{"c0", "c1", "c2", "c3", "c4"}
	for _, h := range holders {
		if err := w.reserve(h, w.soon(), w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	sweep := func(limit int) (ids []int64) {
		settled, err := w.expire(t, limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range settled {
			ids = append(ids, s.ID)
		}
		return ids
	}
	if got := sweep(10); len(got) != 0 {
		t.Fatalf("a sweep before anything is due expired %v", got)
	}
	// c3 ran out first, then c1, c4, c0; c2 has time left
	w.ageBy(t, map[string]time.Duration{"c3": 5 * time.Hour, "c1": 4 * time.Hour,
		"c4": 3 * time.Hour, "c0": 2 * time.Hour})
	first := sweep(2)
	if st := w.statusOf(t); len(first) != 2 || st["c3"] != "expired" || st["c1"] != "expired" ||
		st["c4"] != "active" || st["c0"] != "active" {
		t.Fatalf("a sweep of at most 2 expired %v: %v", first, st)
	}
	rest := sweep(200)
	if st := w.statusOf(t); len(rest) != 2 || st["c4"] != "expired" || st["c0"] != "expired" ||
		st["c2"] != "active" || st["h"] != "active" {
		t.Fatalf("the rest of the sweep expired %v: %v", rest, st)
	}
	for _, id := range rest {
		if slices.Contains(first, id) {
			t.Fatalf("reservation %d expired twice", id)
		}
	}
	if got := sweep(200); len(got) != 0 {
		t.Fatalf("a sweep repeated expired %v", got)
	}
	if err := w.reserve("c0", w.soon(), w.line(0, 0, 4)); err != nil {
		t.Fatalf("holding again after expiring: %v", err)
	}
	if st := w.stock(t, w.variants[0])[0]; st.Reserved != 6 { // "h" 1 + "c2" 1 + "c0" 4
		t.Fatalf("%+v", st)
	}
	// a sweep clamps its page to 1..MaxPage
	w.age(t, "c0", "c2", "h")
	if got := sweep(-5); len(got) != 1 {
		t.Fatalf("a sweep of at most -5 expired %v, want one", got)
	}
	w.reconciled(t)
}

// A hold that has run out of time promises nothing, whether or not the sweep has reached it: its
// units can be reserved by anybody (even its own holder) and it cannot ship.
func TestAHoldThatRanOutPromisesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.receive(t, w.line(0, 0, 1), w.line(1, 0, 3))
	if err := w.reserve("cart-a", w.soon(), w.line(0, 0, 1), w.line(1, 0, 2)); err != nil {
		t.Fatal(err)
	}
	w.age(t, "cart-a")

	// it cannot ship, and the refusal rolls everything back
	if _, err := w.settle(t, "cart-a", true, 2); refusal(err) != inventory.NothingToCommit {
		t.Fatalf("shipping a hold that expired an hour ago: %v", err)
	}
	if st := w.stock(t, w.variants[0], w.variants[1]); st[0].OnHand != 1 || st[1].OnHand != 3 {
		t.Fatalf("the refused shipment changed the shelves: %+v", st)
	}
	// another buyer is not told "out of stock" for a unit whose hold ran out: that hold ends
	// first, on the items asked for (and on those only)
	if err := w.reserve("cart-b", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatalf("another buyer, the only unit's hold expired an hour ago: %v", err)
	}
	if got, want := [2]int64{w.reservedOf(t, 0), w.reservedOf(t, 1)}, [2]int64{1, 2}; got != want {
		t.Fatalf("promised %v after cart-b reserved, want %v (cart-a's other hold is still there)",
			got, want)
	}
	// the holder itself can hold the item again after its own hold ran out
	w.age(t, "cart-b")
	if err := w.reserve("cart-b", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatalf("the same holder after its own hold ran out: %v", err)
	}
	// a refused reservation ends nothing: its transaction is rolled back with the refusal
	w.age(t, "cart-b")
	if err := w.reserve("cart-c", w.soon(), w.line(0, 0, 1), w.line(1, 0, 9)); refusal(err) !=
		inventory.OutOfStock {
		t.Fatalf("%v", err)
	}
	if got := w.reservedOf(t, 0); got != 1 {
		t.Fatalf("a refused reservation ended a hold: %d promised", got)
	}
	w.reconciled(t)
}

// ---- Holders ----

// A holder holds at most MaxHeldItems items, the number its release and its commit handle: a cart
// of more is refused, so that nothing is left promised that cannot be given back.
func TestAHolderHoldsAtMostWhatItCanLetGoOf(t *testing.T) {
	t.Parallel()
	const items = inventory.MaxHeldItems + 1
	w := newWorld(t, items)
	var all []inventory.Line
	for i := range items {
		all = append(all, w.line(i, 0, 1))
	}
	w.receive(t, all[:inventory.MaxLines]...)
	w.receive(t, all[inventory.MaxLines:]...)
	if err := w.reserve("cart", w.soon(), all[:inventory.MaxHeldItems]...); err != nil {
		t.Fatalf("a cart of %d items: %v", inventory.MaxHeldItems, err)
	}
	if err := w.reserve("cart", w.soon(), all[inventory.MaxHeldItems]); refusal(err) !=
		inventory.HolderAtItsLimit {
		t.Fatalf("a cart of %d items: %v", items, err)
	}
	if st := w.stock(t, w.variants[inventory.MaxHeldItems])[0]; st.Reserved != 0 {
		t.Fatalf("the refused item is promised: %+v", st)
	}
	// everything it holds can be shipped or given back in one go
	released, err := w.settle(t, "cart", false, 0)
	if err != nil || len(released) != inventory.MaxHeldItems {
		t.Fatalf("released %d of %d: %v", len(released), inventory.MaxHeldItems, err)
	}
	var left int64
	if err := w.shop.DB().QueryRow(`SELECT count(*) FROM inventory.reservations
		WHERE tenant_id = $1 AND holder = 'cart' AND status = 'active'`, int64(w.tenant)).Scan(
		&left); err != nil || left != 0 {
		t.Fatalf("%d reservations of the holder are still active: %v", left, err)
	}
	// ... and once it let go it can hold as many again, however many writers add to its cart
	// together: two that would take it past the limit between them take turns, and one is refused
	if err := w.reserve("cart", w.soon(), all[:100]...); err != nil {
		t.Fatalf("holding again after letting go: %v", err)
	}
	// 100 held, 60 more, and 41 more: 201
	errs := testpg.Together(2, func(i int) error {
		if i == 0 {
			return w.reserve("cart", w.soon(), all[100:160]...)
		}
		return w.reserve("cart", w.soon(), all[160:201]...)
	})
	if (errs[0] == nil) == (errs[1] == nil) {
		t.Fatalf("two writers that take the holder past the limit between them: %v", errs)
	}
	for _, err := range errs {
		if err != nil && refusal(err) != inventory.HolderAtItsLimit {
			t.Fatalf("the writer that took the holder past the limit: %v", err)
		}
	}
	if n := w.count(t, "cart", "active"); n != 160 && n != 141 {
		t.Fatalf("%d reservations held, want 160 or 141", n)
	}
	w.reconciled(t)
}

// count is the number of reservations of the holder in the status.
func (w *world) count(t *testing.T, holder, status string) (n int64) {
	t.Helper()
	if err := w.shop.DB().QueryRow(`SELECT count(*) FROM inventory.reservations
		WHERE tenant_id = $1 AND holder = $2 AND status = $3`, int64(w.tenant), holder,
		status).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// ---- References ----

// A delivery or a count is told once per item: the retry of a receipt or of an adjustment is
// refused, and counts for nothing; another item, another reference, and a reservation have no
// such limit.
func TestAReferenceIsUsedOncePerItem(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	receive := func(reference string, ls ...inventory.Line) error {
		return w.write(func(o inventory.Ops) { get(o.Receive(lines(t, ls...), reference))(t) })
	}
	adjust := func(variant int, reference string, delta int64) error {
		return w.write(func(o inventory.Ops) {
			get(o.Adjust(w.variants[variant], w.sellers[0], delta, reference))(t)
		})
	}
	if err := receive("PO-4711", w.line(0, 0, 10)); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"the same delivery again":                    receive("PO-4711", w.line(0, 0, 10)),
		"the same delivery with another count":       receive("PO-4711", w.line(0, 0, 3)),
		"a count with the reference of the delivery": adjust(0, "PO-4711", -1),
		"a delivery of two items, one of them told": receive("PO-4711", w.line(0, 0, 1),
			w.line(1, 0, 1)),
	} {
		if refusal(err) != inventory.DuplicateReference {
			t.Errorf("%s: %v", name, err)
		}
	}
	if st := w.stock(t, w.variants[0], w.variants[1]); len(st) != 1 || st[0].OnHand != 10 {
		t.Fatalf("a retried delivery was counted: %+v", st)
	}
	for name, err := range map[string]error{
		"the delivery of another item":      receive("PO-4711", w.line(1, 0, 2)),
		"another delivery":                  receive("PO-4712", w.line(0, 0, 1)),
		"a count":                           adjust(0, "count-1", -1),
		"deliveries without a reference":    receive("", w.line(0, 0, 1)),
		"another one without a reference":   receive("", w.line(0, 0, 1)),
		"counts without a reference":        adjust(0, "", 1),
		"another count without a reference": adjust(0, "", 1),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if st := w.stock(t, w.variants[0], w.variants[1]); st[0].OnHand != 10+1-1+1+1+1+1 ||
		st[1].OnHand != 2 {
		t.Fatalf("%+v", st)
	}
	// the reference of a reservation's movement is not one
	if err := w.reserve("a", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := w.reserve("b", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	w.reconciled(t)
}

// ---- Receipts and reservations over the same items ----

// A receipt and a reservation over the same two items, whichever order their lines are in and
// whichever created the items first, take turns: the server detects no deadlock (each one costs
// a second of waiting, which a retry hides).
func TestReceiptsAndReservationsNeverDeadlock(t *testing.T) {
	t.Parallel()
	w := worldIn(t, testpg.Fresh(t), 2) // a database of its own: it counts its deadlocks alone
	w.receive(t, w.line(1, 0, 1000))    // the item of variant 1 gets the lower id
	w.receive(t, w.line(0, 0, 1000))
	deadlocks := func() (n int64) {
		if err := w.shop.DB().QueryRow(`SELECT deadlocks FROM pg_stat_database
			WHERE datname = current_database()`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := deadlocks()
	start := time.Now()
	errs := testpg.Together(16, func(i int) error {
		for round := range 6 {
			var err error
			switch i % 4 {
			case 0:
				err = w.receiveErr(t, lines(t, w.line(0, 0, 1), w.line(1, 0, 1)))
			case 1:
				err = w.reserve(fmt.Sprint("h-", i, "-", round), w.soon(), w.line(0, 0, 1),
					w.line(1, 0, 1))
			case 2:
				err = w.reserve(fmt.Sprint("h-", i, "-", round), w.soon(), w.line(1, 0, 1),
					w.line(0, 0, 1))
			default: // and the other way: giving back, and shipping
				h := fmt.Sprint("h-", i-2, "-", round)
				_, err = w.settle(t, h, round%2 == 0, 2)
				if refusal(err) == inventory.NothingToCommit {
					err = nil
				}
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	for _, err := range errs {
		if err != nil {
			t.Errorf("failed: %v (SQLSTATE %s)", err, platform.SQLState(err))
		}
	}
	if n := deadlocks() - before; n > 0 {
		t.Errorf("%d deadlocks detected by the server in %v", n, time.Since(start))
	}
	w.reconciled(t)
}
