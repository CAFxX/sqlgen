package inventory_test

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
)

// ---- The limits of the inputs, at the edge of each ----

// Every limit accepts the value at it and refuses the one past it.
func TestInputsAcceptTheirLimitsAndNoMore(t *testing.T) {
	t.Parallel()
	line := func(i int, quantity int64) inventory.Line {
		return inventory.Line{Variant: int64(i), Seller: 1, Quantity: quantity}
	}
	many := func(n int) []inventory.Line {
		ls := make([]inventory.Line, n)
		for i := range ls {
			ls[i] = line(i+1, 1)
		}
		return ls
	}
	for name, c := range map[string]struct {
		lines []inventory.Line
		ok    bool
	}{
		"no lines":          {nil, false},
		"one line":          {many(1), true},
		"the most lines":    {many(inventory.MaxLines), true},
		"one line too many": {many(inventory.MaxLines + 1), false},
		"the most of one":   {[]inventory.Line{line(1, inventory.MaxQuantity)}, true},
		"one more of one":   {[]inventory.Line{line(1, inventory.MaxQuantity+1)}, false},
		"none of one":       {[]inventory.Line{line(1, 0)}, false},
		"the most, in two lines": {[]inventory.Line{line(1, inventory.MaxQuantity-1), line(1, 1)},
			true},
		"one more, in two lines": {[]inventory.Line{line(1, inventory.MaxQuantity), line(1, 1)},
			false},
		"the lowest variant":         {[]inventory.Line{line(1, 1)}, true},
		"a variant before the first": {[]inventory.Line{line(0, 1)}, false},
	} {
		_, err := inventory.NewLines(c.lines...)
		if (err == nil) != c.ok || err != nil && !errors.Is(err, inventory.ErrBad) {
			t.Errorf("%s: %v", name, err)
		}
	}

	for name, c := range map[string]struct {
		holder string
		ok     bool
	}{
		"nothing":                 {"", false},
		"one character":           {"h", true},
		"the most":                {strings.Repeat("h", inventory.MaxHolderLength), true},
		"one more":                {strings.Repeat("h", inventory.MaxHolderLength+1), false},
		"the most, in characters": {strings.Repeat("é", inventory.MaxHolderLength), true},
		"one more, in characters": {strings.Repeat("é", inventory.MaxHolderLength+1), false},
	} {
		_, err := inventory.NewHolder(c.holder)
		if (err == nil) != c.ok || err != nil && !errors.Is(err, inventory.ErrBad) {
			t.Errorf("a holder of %s: %v", name, err)
		}
	}
}

// The limits of the operations on the stock: what is at the limit is accepted (and does what it
// says), what is past it is refused before anything is written.
func TestOperationsAcceptTheirLimitsAndNoMore(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	maxRef := strings.Repeat("é", inventory.MaxReferenceLength)
	w.receive(t, w.line(0, 0, 1))
	if err := w.write(func(o inventory.Ops) {
		get(o.Receive(lines(t, w.line(0, 0, 1)), maxRef))(t)
	}); err != nil {
		t.Fatalf("a reference of the most characters: %v", err)
	}
	refused := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, inventory.ErrBad) {
			t.Errorf("%s: %v", what, err)
		}
	}
	accepted := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("%s: %v", what, err)
		}
	}
	// the operations that validate before they queue: nothing is written, whatever follows
	_ = w.write(func(o inventory.Ops) {
		refused("a reference of one more", second(o.Receive(lines(t, w.line(0, 0, 1)),
			maxRef+"é")))
		refused("an adjustment's reference of one more", second(o.Adjust(1, 1, 1, maxRef+"é")))
		_, err := o.Adjust(1, 1, inventory.MaxQuantity, maxRef)
		accepted("the most found, with a reference of the most characters", err)
		_, err = o.Adjust(1, 1, -inventory.MaxQuantity, "c")
		accepted("the most lost", err)
		refused("one more found", second(o.Adjust(1, 1, inventory.MaxQuantity+1, "c")))
		refused("one more lost", second(o.Adjust(1, 1, -inventory.MaxQuantity-1, "c")))
		refused("nothing found", second(o.Adjust(1, 1, 0, "c")))
		_, err = o.SetBackorderLimit(1, 1, inventory.MaxBackorderLimit)
		accepted("the most backorder", err)
		_, err = o.SetBackorderLimit(1, 1, 0)
		accepted("no backorder", err)
		refused("one more backorder", second(o.SetBackorderLimit(1, 1,
			inventory.MaxBackorderLimit+1)))
		refused("a backorder of -1", second(o.SetBackorderLimit(1, 1, -1)))
		of := inventory.Holder("h").Query()
		_, err = o.Commit(of, 1)
		accepted("a shipment of the first seller", err)
		_, err = o.Commit(of, math.MaxInt64)
		accepted("a shipment of the last seller", err)
		refused("a shipment of no seller", second(o.Commit(of, inventory.EverySeller)))
		refused("a shipment of seller -1", second(o.Commit(of, -1)))
		_, err = o.StockOf(make1(inventory.MaxLines))
		accepted("the stock of the most variants", err)
		refused("the stock of one more", second(o.StockOf(make1(inventory.MaxLines+1))))
		refused("the stock of variant 0", second(o.StockOf([]int64{0})))
		_, err = o.StockOf([]int64{1})
		accepted("the stock of variant 1", err)
	})
}

// make1 is n variant ids, from 1.
func make1(n int) []int64 {
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	return ids
}

// A page of a list is clamped to 1..MaxPage, whatever limit is asked for.
func TestPagesAreClamped(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 3)
	w.receive(t, w.line(0, 0, 1), w.line(1, 0, 1), w.line(2, 0, 1))
	w.receive(t, w.line(0, 0, 1))
	var item int64
	if err := w.shop.DB().QueryRow(`SELECT min(id) FROM inventory.stock_items
		WHERE tenant_id = $1`, int64(w.tenant)).Scan(&item); err != nil {
		t.Fatal(err)
	}
	page := func(limit int) (movements, reconciliations int) {
		var l *sqlgen.SliceFuture[inventory.Movement]
		var r *sqlgen.SliceFuture[inventory.Reconciliation]
		if err := w.read(func(o inventory.Ops) {
			l, r = o.Ledger(item, 0, limit), o.Reconcile(0, limit)
		}); err != nil {
			t.Fatal(err)
		}
		return len(get(l.Get())(t)), len(get(r.Get())(t))
	}
	// the first item has two movements, and there are three items
	for _, c := range []struct{ limit, movements, reconciliations int }{{-3, 1, 1}, {0, 1, 1},
		{1, 1, 1}, {2, 2, 2}, {inventory.MaxPage, 2, 3}, {inventory.MaxPage * 10, 2, 3}} {
		if m, r := page(c.limit); m != c.movements || r != c.reconciliations {
			t.Errorf("a page of %d: %d movements and %d reconciliations, want %d and %d", c.limit,
				m, r, c.movements, c.reconciliations)
		}
	}
}

// The ledger and the reservations agree with the balance of an item exactly when the shelf and the
// promise equal the sums of the ledger and the promise equals the quantity of the active holds.
func TestConsistentIsWhatTheThreeSumsAgreeOn(t *testing.T) {
	t.Parallel()
	agree := inventory.Reconciliation{StockItemID: 1, OnHand: 5, Reserved: 3, LedgerOnHand: 5,
		LedgerReserved: 3, PromisedQuantity: 3}
	if !inventory.Consistent(agree) {
		t.Fatalf("%+v is consistent", agree)
	}
	for name, mutate := range map[string]func(*inventory.Reconciliation){
		"a shelf that is not the ledger's": func(r *inventory.Reconciliation) { r.OnHand++ },
		"a ledger that is not the shelf's": func(r *inventory.Reconciliation) {
			r.LedgerOnHand++
		},
		"a promise that is not the ledger's": func(r *inventory.Reconciliation) { r.Reserved++ },
		"a ledger that is not the promise's": func(r *inventory.Reconciliation) {
			r.LedgerReserved++
		},
		"reservations that are not the promise": func(r *inventory.Reconciliation) {
			r.PromisedQuantity++
		},
		"a promise that holds do not explain": func(r *inventory.Reconciliation) {
			r.PromisedQuantity--
		},
	} {
		r := agree
		mutate(&r)
		if inventory.Consistent(r) {
			t.Errorf("%s: %+v is consistent", name, r)
		}
	}
}

// A holder's reservations are listed by stock item, then by id, whatever order they were made in.
func TestAHoldersReservationsAreListedByItem(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 3)
	w.receive(t, w.line(0, 0, 5), w.line(1, 0, 5), w.line(2, 0, 5))
	if err := w.reserve("h", w.soon(), w.line(2, 0, 1), w.line(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.settle(t, "h", false, 0); err != nil {
		t.Fatal(err)
	}
	if err := w.reserve("h", w.soon(), w.line(1, 0, 1), w.line(0, 0, 2)); err != nil {
		t.Fatal(err)
	}
	var f *sqlgen.SliceFuture[inventory.Reservation]
	if err := w.read(func(o inventory.Ops) { f = o.ReservationsOf(holder(t, "h")) }); err != nil {
		t.Fatal(err)
	}
	got := get(f.Get())(t)
	if len(got) != 4 {
		t.Fatalf("%d reservations, want 4", len(got))
	}
	for i := 1; i < len(got); i++ {
		a, b := got[i-1], got[i]
		if a.StockItemID > b.StockItemID || a.StockItemID == b.StockItemID && a.ID >= b.ID {
			t.Fatalf("reservations %d and %d are out of order: %+v then %+v", i-1, i, a, b)
		}
	}
}
