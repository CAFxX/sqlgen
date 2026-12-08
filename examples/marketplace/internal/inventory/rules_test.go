package inventory_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

func (w *world) stock(t *testing.T, variants ...int64) []inventory.Stock {
	t.Helper()
	var f *sqlgen.SliceFuture[inventory.Stock]
	if err := w.read(func(o inventory.Ops) { f = get(o.StockOf(variants))(t) }); err != nil {
		t.Fatal(err)
	}
	return get(f.Get())(t)
}

// ---- Backorders ----

// An adjustment is accepted up to the edge: the shelf may drop to nothing, and to what the promise
// needs (the promise past the shelf is covered by the backorder limit); one unit further is
// refused with the reason, not by a constraint.
func TestAdjustmentsStopExactlyAtTheEdge(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.receive(t, w.line(0, 0, 3), w.line(1, 0, 5))
	v, sl := w.variants, w.sellers
	if err := w.backorder(t, v[0], sl[0], 2); err != nil { // room to promise past nothing
		t.Fatal(err)
	}
	if err := w.adjust(t, v[0], sl[0], -4); refusal(err) != inventory.AdjustRefused {
		t.Fatalf("a loss of one more than the shelf: %v", err)
	}
	if err := w.adjust(t, v[0], sl[0], -3); err != nil {
		t.Fatalf("a loss of the whole shelf: %v", err)
	}
	// 5 on the shelf and 7 promised, 2 of them on backorder: the shelf cannot drop at all
	if err := w.backorder(t, v[1], sl[0], 2); err != nil {
		t.Fatal(err)
	}
	if err := w.reserve("b", w.soon(), w.line(1, 0, 7)); err != nil {
		t.Fatal(err)
	}
	if err := w.adjust(t, v[1], sl[0], -1); refusal(err) != inventory.AdjustRefused {
		t.Fatalf("a loss that leaves the promise one past the backorder limit: %v", err)
	}
	if err := w.adjust(t, v[1], sl[0], 1); err != nil {
		t.Fatal(err)
	}
	if err := w.adjust(t, v[1], sl[0], -1); err != nil {
		t.Fatalf("a loss that leaves the promise exactly covered: %v", err)
	}
	w.reconciled(t)
}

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
		return w.write(func(o inventory.Ops) {
			get(o.Commit(inventory.Holder("buyer").Query(), sl[0]))(t)
		})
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
		"a reference used twice": {w.write(func(o inventory.Ops) {
			get(o.Adjust(v[0], sl[0], 1, "twice"))(t)
			get(o.Adjust(v[0], sl[0], 1, "twice"))(t)
		}), inventory.DuplicateReference},
	} {
		if got := refusal(c.err); got != c.want {
			t.Errorf("%s: refusal %v (%v), want %v", name, got, c.err, c.want)
		}
	}
	if _, err := w.settle(t, "nobody", true, sl[0]); refusal(err) != inventory.NothingToCommit {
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
		o.Reserve(holder(t, "y"), w.soon(), given(t, w.line(1, 1, 1))) // no stock: refused
	})
	if refusal(err) != inventory.OutOfStock {
		t.Fatalf("%v", err)
	}
	if st := w.stock(t, w.variants[0])[0]; st.OnHand != 3 {
		t.Fatalf("the receipt of a rolled back pipeline stayed: %+v", st)
	}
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
		func(o inventory.Ops) { get(o.Adjust(k.variant, k.seller, -2, w.ref("count")))(t) },
		func(o inventory.Ops) { o.Reserve(holder(t, "a"), w.soon(), given(t, w.line(0, 0, 3))) },
		func(o inventory.Ops) { o.Reserve(holder(t, "b"), w.soon(), given(t, w.line(0, 0, 2))) },
		func(o inventory.Ops) { o.Release(inventory.Holder("b").Query(), inventory.EverySeller) },
		func(o inventory.Ops) { get(o.Commit(inventory.Holder("a").Query(), k.seller))(t) },
		func(o inventory.Ops) { o.Reserve(holder(t, "c"), w.soon(), given(t, w.line(0, 0, 1))) },
	}
	for _, step := range steps {
		if err := w.write(step); err != nil {
			t.Fatal(err)
		}
	}
	w.age(t, "c")
	if _, err := w.expire(t, 10); err != nil {
		t.Fatal(err)
	}
	var item int64
	if err := w.shop.DB().QueryRow(`SELECT id FROM inventory.stock_items WHERE tenant_id = $1`,
		int64(w.tenant)).Scan(&item); err != nil {
		t.Fatal(err)
	}
	var movements []inventory.Movement
	for after := int64(0); ; {
		var f *sqlgen.SliceFuture[inventory.Movement]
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
	var s *sqlgen.SliceFuture[inventory.Stock]
	var r *sqlgen.SliceFuture[inventory.Reservation]
	var l *sqlgen.SliceFuture[inventory.Movement]
	var c *sqlgen.SliceFuture[inventory.Reconciliation]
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
	err := b.app.Write(t.Context(), b.tenant, func(p *sqlgen.Pipeline) error {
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
