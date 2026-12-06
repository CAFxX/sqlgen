package inventory_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

func (w *world) stock(t *testing.T, variants ...int64) []inventory.Stock {
	t.Helper()
	var f *runtime.SliceFuture[inventory.Stock]
	if err := w.read(func(o inventory.Ops) { f = get(o.StockOf(variants))(t) }); err != nil {
		t.Fatal(err)
	}
	return get(f.Get())(t)
}

// ---- Backorders ----

// Units can be promised past the shelf up to the backorder limit and no further; they ship only
// when they have arrived, and a shipment that cannot be made in full changes nothing.
func TestBackorders(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.receive(t, w.line(0, 0, 2), w.line(1, 0, 5))
	v, sl := w.variants, w.sellers
	if err := w.backorder(t, v[0], sl[0], 3); err != nil {
		t.Fatal(err)
	}
	// the backorder of variant 0 takes 3 of what is not there yet
	if err := w.reserve("buyer", w.soon(), w.line(0, 0, 5), w.line(1, 0, 1)); err != nil {
		t.Fatal(err)
	}
	s := w.stock(t, w.variants[0])[0]
	if s.OnHand != 2 || s.Reserved != 5 || s.Available != 0 || s.Promisable != 0 ||
		s.BackorderLimit != 3 {
		t.Fatalf("a backordered item: %+v", s)
	}
	if err := w.reserve("late", w.soon(), w.line(0, 0, 1)); refusal(err) != inventory.OutOfStock {
		t.Fatalf("promising past the backorder limit: %v", err)
	}
	// the limit cannot drop below what is promised, nor the shelf
	if err := w.backorder(t, v[0], sl[0], 2); refusal(err) != inventory.BackorderRefused {
		t.Fatalf("lowering the limit under the promise: %v", err)
	}
	if err := w.adjust(t, v[0], sl[0], -1); refusal(err) != inventory.AdjustRefused {
		t.Fatalf("a loss that would leave more promised than the limit covers: %v", err)
	}

	commit := func() error {
		return w.write(func(o inventory.Ops) { get(o.Commit("buyer", 2))(t) })
	}
	if err := commit(); refusal(err) != inventory.NothingToCommit {
		t.Fatalf("shipping a backorder before it arrives: %v", err)
	}
	if st := w.stock(t, w.variants[1])[0]; st.OnHand != 5 || st.Reserved != 1 {
		t.Fatalf("a refused shipment moved the other line too: %+v", st)
	}
	w.receive(t, w.line(0, 0, 3))
	if err := commit(); err != nil {
		t.Fatal(err)
	}
	for i, want := range [][2]int64{{0, 0}, {4, 0}} {
		if st := w.stock(t, w.variants[i])[0]; st.OnHand != want[0] || st.Reserved != want[1] {
			t.Fatalf("after the shipment variant %d is %+v, want on hand %d, promised %d", i, st,
				want[0], want[1])
		}
	}
	w.reconciled(t)
	if err := commit(); refusal(err) != inventory.NothingToCommit {
		t.Fatalf("shipping twice: %v", err)
	}
}

// ---- Expiry ----

// Reservations expire in the future, within a month; a sweep gives back the ones due, the earliest
// first, a page at a time; a holder can hold an item again once it let go of it.
func TestExpiry(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 10))
	now := time.Now().UTC().Truncate(time.Second)
	for name, at := range map[string]time.Time{"in the past": now.Add(-time.Hour),
		"too far": now.Add(inventory.MaxReservationLife + time.Hour)} {
		if err := w.reserve("h", at, w.line(0, 0, 1)); refusal(err) != inventory.BadExpiry {
			t.Errorf("a reservation expiring %s: %v", name, err)
		}
	}
	longest := now.Add(inventory.MaxReservationLife - time.Minute)
	if err := w.reserve("h", longest, w.line(0, 0, 1)); err != nil {
		t.Fatalf("a reservation for just under the longest life: %v", err)
	}
	for i := range 5 {
		at := now.Add(time.Duration(2+i) * time.Hour)
		if err := w.reserve(fmt.Sprint("c", i), at, w.line(0, 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	sweep := func(due time.Time, limit int) (ids []int64) {
		settled, err := w.expire(t, due, limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range settled {
			ids = append(ids, s.ID)
		}
		return ids
	}
	if got := sweep(now.Add(time.Hour), 10); len(got) != 0 {
		t.Fatalf("a sweep before anything is due expired %v", got)
	}
	first := sweep(now.Add(10*time.Hour), 2) // c0 and c1 expire first (2h, 3h), of c0..c3 due
	if len(first) != 2 {
		t.Fatalf("a sweep of at most 2 expired %v", first)
	}
	held := func() (n int) {
		_, res := w.state(t)
		for _, r := range res {
			if r.status == "active" {
				n++
			}
		}
		return n
	}
	if n := held(); n != 4 {
		t.Fatalf("%d reservations held after expiring 2 of 6, want 4", n)
	}
	rest := sweep(now.Add(10*time.Hour), 200)
	if len(rest) != 3 { // c2..c4 are due too; "h" lasts a month
		t.Fatalf("the rest of the sweep expired %v", rest)
	}
	for _, id := range rest {
		if slices.Contains(first, id) {
			t.Fatalf("reservation %d expired twice", id)
		}
	}
	if got := sweep(now.Add(10*time.Hour), 200); len(got) != 0 {
		t.Fatalf("a sweep repeated expired %v", got)
	}
	if err := w.reserve("c0", w.soon(), w.line(0, 0, 4)); err != nil {
		t.Fatalf("holding again after expiring: %v", err)
	}
	if st := w.stock(t, w.variants[0])[0]; st.Reserved != 5 { // "h" 1 + "c0" 4
		t.Fatalf("%+v", st)
	}
	w.reconciled(t)
}

// ---- Failure paths ----

func TestRefusals(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.receive(t, w.line(0, 0, 3))
	if err := w.reserve("h", w.soon(), w.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	v, sl := w.variants, w.sellers
	by := func(h string, ls ...inventory.Line) error { return w.reserve(h, w.soon(), ls...) }
	for name, c := range map[string]struct {
		err  error
		want inventory.Refusal
	}{
		"holding an item twice":     {by("h", w.line(0, 0, 1)), inventory.AlreadyHeld},
		"an item that has no stock": {by("x", w.line(1, 0, 1)), inventory.OutOfStock},
		"an item at another seller": {by("x", w.line(0, 1, 1)), inventory.OutOfStock},
		"more than there is":        {by("x", w.line(0, 0, 3)), inventory.OutOfStock},
		"one line too many": {by("x", w.line(0, 0, 1), w.line(1, 0, 1)),
			inventory.OutOfStock},
		"adjusting what is not there": {w.adjust(t, v[1], sl[0], 1), inventory.AdjustRefused},
		"a loss below the shelf":      {w.adjust(t, v[0], sl[0], -4), inventory.AdjustRefused},
		"a loss below the promise":    {w.adjust(t, v[0], sl[0], -3), inventory.AdjustRefused},
		"a backorder limit of nothing": {w.backorder(t, v[1], sl[0], 1),
			inventory.BackorderRefused},
	} {
		if got := refusal(c.err); got != c.want {
			t.Errorf("%s: refusal %v (%v), want %v", name, got, c.err, c.want)
		}
	}
	if _, err := w.settle(t, "nobody", true, 1); refusal(err) != inventory.NothingToCommit {
		t.Errorf("shipping nothing: %v", err)
	}
	// receiving what the catalog or the seller do not know is a foreign key violation
	for name, l := range map[string]inventory.Line{
		"an unknown variant": {Variant: 9999999, Seller: sl[0], Quantity: 1},
		"an unknown seller":  {Variant: v[0], Seller: 9999999, Quantity: 1},
	} {
		if err := w.receiveErr(t, lines(t, l)); platform.SQLState(err) != "23503" {
			t.Errorf("receiving %s: %v", name, err)
		}
	}
	// a release of nothing is nothing
	if released, err := w.settle(t, "nobody", false, 0); err != nil || len(released) != 0 {
		t.Errorf("releasing a holder that holds nothing: %v, %v", released, err)
	}
	// every refused operation left the stock as it was
	if st := w.stock(t, w.variants[0])[0]; st.OnHand != 3 || st.Reserved != 1 {
		t.Fatalf("after the refusals: %+v", st)
	}
	if n := w.reconciled(t); n != 1 {
		t.Fatalf("%d stock items after the refusals, want 1", n)
	}
	// a pipeline that fails part-way is rolled back whole
	err := w.write(func(o inventory.Ops) {
		get(o.Receive(lines(t, w.line(0, 0, 100)), "big delivery"))(t)
		o.Reserve(holder(t, "y"), w.soon(), lines(t, w.line(1, 1, 1))) // no stock: refused
	})
	if refusal(err) != inventory.OutOfStock {
		t.Fatalf("%v", err)
	}
	if st := w.stock(t, w.variants[0])[0]; st.OnHand != 3 {
		t.Fatalf("the receipt of a rolled back pipeline stayed: %+v", st)
	}
}

// ---- Protection in the database ----

// The balance and the ledger cannot be put in a state no operation could reach, whoever writes.
func TestTheDatabaseKeepsTheStockSound(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 3))
	if err := w.reserve("h", w.soon(), w.line(0, 0, 2)); err != nil {
		t.Fatal(err)
	}
	tenant := w.tenant
	for name, c := range map[string]struct{ sql, constraint, state string }{
		"a negative shelf": {`UPDATE inventory.stock_items SET on_hand = -1 WHERE tenant_id = $1`,
			"stock_items_on_hand_check", ""},
		"a negative promise": {`UPDATE inventory.stock_items SET reserved = -1
			WHERE tenant_id = $1`, "stock_items_reserved_check", ""},
		"a promise past the shelf": {`UPDATE inventory.stock_items SET reserved = 4
			WHERE tenant_id = $1`, "stock_promised_within_backorder", ""},
		"a shelf below the promise": {`UPDATE inventory.stock_items SET on_hand = 1
			WHERE tenant_id = $1`, "stock_promised_within_backorder", ""},
		"a movement of the wrong shape": {`INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta) SELECT $1, id, 'receipt', -1, 0
			FROM inventory.stock_items WHERE tenant_id = $1`,
			"movements_have_the_shape_of_their_kind", ""},
		"a reserve without a reservation": {`INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta) SELECT $1, id, 'reserve', 0, 1
			FROM inventory.stock_items WHERE tenant_id = $1`, "movements_of_reservations", ""},
		"a rewritten movement": {`UPDATE inventory.stock_movements SET on_hand_delta = 100
			WHERE tenant_id = $1`, "", "42501"},
		"an erased movement": {`DELETE FROM inventory.stock_movements WHERE tenant_id = $1`, "",
			"42501"},
		"an emptied ledger": {`TRUNCATE inventory.stock_movements`, "", "42501"},
		"a reservation settled without a time": {`UPDATE inventory.reservations
			SET status = 'released' WHERE tenant_id = $1`,
			"reservations_are_settled_once_over", ""},
		"a reservation of nothing": {`UPDATE inventory.reservations SET quantity = 0
			WHERE tenant_id = $1`, "reservations_quantity_check", ""},
	} {
		args := []any{int64(tenant)}
		if c.sql == `TRUNCATE inventory.stock_movements` {
			args = nil
		}
		err := w.d.AsOwner(t, tenant, c.sql, args...)
		if c.constraint != "" && platform.Constraint(err) != c.constraint ||
			c.state != "" && platform.SQLState(err) != c.state {
			t.Errorf("%s: %v", name, err)
		}
	}
	// the application can neither rewrite the ledger nor skip the statements that keep it
	app := w.d.Open(t, platform.RoleApp, false)
	_, err := app.Exec(`UPDATE inventory.stock_movements SET reference = 'x'`)
	if platform.SQLState(err) != "42501" {
		t.Errorf("the application updating the ledger: %v", err)
	}
	w.reconciled(t)
}

// ---- The ledger as a record ----

// Every change is a movement of the kind that explains it, in order, and the ledger is read in
// pages.
func TestTheLedgerExplainsEveryChange(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	k := itemKey{w.variants[0], w.sellers[0]}
	w.receive(t, w.line(0, 0, 10))
	steps := []func(o inventory.Ops){
		func(o inventory.Ops) { get(o.Adjust(k.variant, k.seller, -2, "count"))(t) },
		func(o inventory.Ops) { o.Reserve(holder(t, "a"), w.soon(), lines(t, w.line(0, 0, 3))) },
		func(o inventory.Ops) { o.Reserve(holder(t, "b"), w.soon(), lines(t, w.line(0, 0, 2))) },
		func(o inventory.Ops) { o.Release("b") },
		func(o inventory.Ops) { get(o.Commit("a", 1))(t) },
		func(o inventory.Ops) { o.Reserve(holder(t, "c"), w.soon(), lines(t, w.line(0, 0, 1))) },
	}
	for _, step := range steps {
		if err := w.write(step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.expire(t, time.Now().Add(2*time.Hour), 10); err != nil {
		t.Fatal(err)
	}
	var item int64
	if err := w.shop.DB().QueryRow(`SELECT id FROM inventory.stock_items WHERE tenant_id = $1`,
		int64(w.tenant)).Scan(&item); err != nil {
		t.Fatal(err)
	}
	var movements []inventory.Movement
	for after := int64(0); ; {
		var f *runtime.SliceFuture[inventory.Movement]
		if err := w.read(func(o inventory.Ops) { f = o.Ledger(item, after, 3) }); err != nil {
			t.Fatal(err)
		}
		page := get(f.Get())(t)
		if len(page) == 0 {
			break
		}
		if len(page) > 3 {
			t.Fatalf("a page of %d", len(page))
		}
		movements, after = append(movements, page...), page[len(page)-1].ID
	}
	type m struct {
		kind         string
		onHand, resv int64
		hasRes       bool
	}
	var got []m
	for _, x := range movements {
		got = append(got, m{x.Kind, x.OnHandDelta, x.ReservedDelta, x.ReservationID != nil})
	}
	want := []m{{"receipt", 10, 0, false}, {"adjustment", -2, 0, false}, {"reserve", 0, 3, true},
		{"reserve", 0, 2, true}, {"release", 0, -2, true}, {"ship", -3, -3, true},
		{"reserve", 0, 1, true}, {"expire", 0, -1, true}}
	if !slices.Equal(got, want) {
		t.Fatalf("the ledger is\n%v\nwant\n%v", got, want)
	}
	if !slices.IsSortedFunc(movements, func(a, b inventory.Movement) int {
		return int(a.ID - b.ID)
	}) {
		t.Fatal("the ledger is not in order")
	}
	st := w.stock(t, w.variants[0])[0]
	if st.OnHand != 5 || st.Reserved != 0 || st.Available != 5 || st.Promisable != 5 {
		t.Fatalf("%+v", st)
	}
	w.reconciled(t)
}

// ---- The availability contract ----

// available and promisable are what their definitions say, whatever the stock.
func TestAvailabilityColumns(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 6)
	r := rand.New(rand.NewPCG(8, 8))
	for i := range w.variants {
		w.receive(t, w.line(i, 0, 1+r.Int64N(20)))
		limit := r.Int64N(10)
		if err := w.backorder(t, w.variants[i], w.sellers[0], limit); err != nil {
			t.Fatal(err)
		}
		if q := r.Int64N(25); q > 0 {
			_ = w.reserve(fmt.Sprint("h", i), w.soon(), w.line(i, 0, q)) // refused when over
		}
	}
	rows := w.stock(t, w.variants...)
	if len(rows) != len(w.variants) {
		t.Fatalf("%d rows for %d variants", len(rows), len(w.variants))
	}
	for _, s := range rows {
		if s.Available != max(s.OnHand-s.Reserved, 0) ||
			s.Promisable != s.OnHand+s.BackorderLimit-s.Reserved || s.Promisable < 0 ||
			s.Reserved > s.OnHand+s.BackorderLimit {
			t.Fatalf("%+v", s)
		}
	}
	if !slices.IsSortedFunc(rows, func(a, b inventory.Stock) int {
		return int(a.VariantID - b.VariantID)
	}) {
		t.Fatal("rows are not in variant order")
	}
	if got := w.stock(t, 987654321); len(got) != 0 {
		t.Fatalf("an unknown variant has stock: %+v", got)
	}
}

// ---- Tenants ----

// Tenants are strangers: one cannot see, reserve or write the stock of another.
func TestTenantsAreStrangers(t *testing.T) {
	t.Parallel()
	a, b := newWorld(t, 1), newWorld(t, 1)
	a.receive(t, a.line(0, 0, 5))
	if err := a.reserve("h", a.soon(), a.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	var s *runtime.SliceFuture[inventory.Stock]
	var r *runtime.SliceFuture[inventory.Reservation]
	var l *runtime.SliceFuture[inventory.Movement]
	var c *runtime.SliceFuture[inventory.Reconciliation]
	var item int64
	if err := a.shop.DB().QueryRow(`SELECT id FROM inventory.stock_items WHERE tenant_id = $1`,
		int64(a.tenant)).Scan(&item); err != nil {
		t.Fatal(err)
	}
	if err := b.read(func(o inventory.Ops) {
		s, r, l, c = get(o.StockOf(a.variants))(t), o.ReservationsOf("h"), o.Ledger(item, 0, 100),
			o.Reconcile(0, 100)
	}); err != nil {
		t.Fatal(err)
	}
	n := len(get(s.Get())(t)) + len(get(r.Get())(t)) + len(get(l.Get())(t)) +
		len(get(c.Get())(t))
	if n != 0 {
		t.Fatalf("another tenant reads %d rows", n)
	}
	// b reserves a's stock with a's ids: there is none in b's marketplace
	if err := b.reserve("h", b.soon(), a.line(0, 0, 1)); refusal(err) != inventory.OutOfStock {
		t.Errorf("reserving another tenant's stock: %v", err)
	}
	// b's session writing rows of a
	err := b.app.Write(t.Context(), b.tenant, func(p *runtime.Pipeline) error {
		inventory.In(p, a.tenant).Receive(lines(t, a.line(0, 0, 1)), "x")
		return nil
	})
	if platform.SQLState(err) != "42501" {
		t.Errorf("writing another tenant's stock: %v", err)
	}
	if st := a.stock(t, a.variants[0])[0]; st.OnHand != 5 || st.Reserved != 1 {
		t.Fatalf("%+v", st)
	}
}
