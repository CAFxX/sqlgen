package inventory_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// world is a marketplace of a test's own: variants to stock and two sellers to stock them at.
type world struct {
	d        *testpg.DB
	shop     *testpg.Shop
	app      *platform.DB
	tenant   platform.TenantID
	variants []int64
	sellers  []int64
}

func newWorld(t *testing.T, variants int) *world {
	t.Helper()
	d := testpg.Get(t)
	shop := d.NewShop(t)
	app := d.Platform(t, platform.RoleApp)
	app.SQL().SetMaxOpenConns(4) // enough to race, few enough to leave the server's slots to others
	w := &world{d: d, shop: shop, app: app,
		tenant:  shop.Tenant,
		sellers: []int64{shop.Seller}}
	for i := range variants {
		for _, o := range shop.Offers(t, shop.Product(t, fmt.Sprint("product ", i), 100)) {
			w.variants = append(w.variants, o.Variant)
		}
	}
	party := shop.Party(t, "Second seller")
	second := shop.ID(t, `INSERT INTO sellers.sellers (tenant_id, party_id, slug, status)
		VALUES ($1, $2, 'second', 'active') RETURNING id`, int64(w.tenant), party)
	shop.Exec(t, `INSERT INTO sellers.fulfillment_locations (tenant_id, seller_id, country, city,
		postal_code, address_line) VALUES ($1, $2, 'DE', 'Berlin', '10115', '2 Spree Street')`,
		int64(w.tenant), second)
	w.sellers = append(w.sellers, second)
	return w
}

func (w *world) write(queue func(o inventory.Ops)) error {
	return w.app.Write(context.Background(), w.tenant, func(p *runtime.Pipeline) error {
		queue(inventory.In(p, w.tenant))
		return nil
	})
}

func (w *world) read(queue func(o inventory.Ops)) error {
	return w.app.Read(context.Background(), w.tenant, func(p *runtime.Pipeline) error {
		queue(inventory.In(p, w.tenant))
		return nil
	})
}

func get[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func refusal(err error) inventory.Refusal {
	r, _ := inventory.AsRefusal(err)
	return r
}

func lines(t *testing.T, ls ...inventory.Line) inventory.Lines {
	t.Helper()
	return get(inventory.NewLines(ls...))(t)
}

func holder(t *testing.T, s string) inventory.Holder {
	t.Helper()
	return get(inventory.NewHolder(s))(t)
}

func (w *world) line(variant, seller int, quantity int64) inventory.Line {
	return inventory.Line{Variant: w.variants[variant], Seller: w.sellers[seller],
		Quantity: quantity}
}

func (w *world) receive(t *testing.T, ls ...inventory.Line) {
	t.Helper()
	if err := w.receiveErr(t, lines(t, ls...)); err != nil {
		t.Fatal(err)
	}
}

func (w *world) receiveErr(t *testing.T, ls inventory.Lines) error {
	t.Helper()
	return w.write(func(o inventory.Ops) { get(o.Receive(ls, "delivery"))(t) })
}

func (w *world) adjust(t *testing.T, variant, seller, delta int64) error {
	t.Helper()
	return w.write(func(o inventory.Ops) { get(o.Adjust(variant, seller, delta, "count"))(t) })
}

func (w *world) backorder(t *testing.T, variant, seller, limit int64) error {
	t.Helper()
	return w.write(func(o inventory.Ops) { get(o.SetBackorderLimit(variant, seller, limit))(t) })
}

// settle commits (n > 0 reservations) or releases the holder's reservations and returns the ids.
func (w *world) settle(t *testing.T, h string, commit bool, n int) ([]inventory.Settled, error) {
	t.Helper()
	var f *runtime.SliceFuture[inventory.Settled]
	err := w.write(func(o inventory.Ops) {
		if commit {
			f = get(o.Commit(holder(t, h), n))(t)
		} else {
			f = o.Release(holder(t, h))
		}
	})
	if err != nil {
		return nil, err
	}
	return f.Get()
}

func (w *world) expire(t *testing.T, due time.Time, limit int) ([]inventory.Settled, error) {
	t.Helper()
	var f *runtime.SliceFuture[inventory.Settled]
	if err := w.write(func(o inventory.Ops) { f = o.ExpireDue(due, limit) }); err != nil {
		return nil, err
	}
	return f.Get()
}

func (w *world) reserve(h string, expires time.Time, ls ...inventory.Line) error {
	hh, err := inventory.NewHolder(h)
	if err != nil {
		return err
	}
	l, err := inventory.NewLines(ls...)
	if err != nil {
		return err
	}
	return w.write(func(o inventory.Ops) { o.Reserve(hh, expires, l) })
}

func (w *world) soon() time.Time { return time.Now().Add(time.Hour) }

type itemKey struct{ variant, seller int64 }

type item struct{ onHand, reserved, limit int64 }

type reservation struct {
	item    itemKey
	holder  string
	status  string
	qty     int64
	expires time.Time
}

// state reads every stock item and reservation, as the control plane sees them.
func (w *world) state(t *testing.T) (map[itemKey]item, []reservation) {
	t.Helper()
	op := w.shop.DB()
	items := map[itemKey]item{}
	rows, err := op.Query(`SELECT variant_id, seller_id, on_hand, reserved, backorder_limit
		FROM inventory.stock_items WHERE tenant_id = $1`, int64(w.tenant))
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var k itemKey
		var it item
		if err := rows.Scan(&k.variant, &k.seller, &it.onHand, &it.reserved,
			&it.limit); err != nil {
			t.Fatal(err)
		}
		items[k] = it
	}
	rows.Close()
	var res []reservation
	rows, err = op.Query(`SELECT s.variant_id, s.seller_id, r.holder, r.status, r.quantity,
			r.expires_at FROM inventory.reservations r JOIN inventory.stock_items s
			ON s.tenant_id = r.tenant_id AND s.id = r.stock_item_id WHERE r.tenant_id = $1`,
		int64(w.tenant))
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var r reservation
		if err := rows.Scan(&r.item.variant, &r.item.seller, &r.holder, &r.status, &r.qty,
			&r.expires); err != nil {
			t.Fatal(err)
		}
		res = append(res, r)
	}
	rows.Close()
	slices.SortFunc(res, func(a, b reservation) int {
		return cmp.Or(cmp.Compare(a.holder, b.holder), cmp.Compare(a.item.variant, b.item.variant),
			cmp.Compare(a.item.seller, b.item.seller), cmp.Compare(a.status, b.status),
			cmp.Compare(a.qty, b.qty))
	})
	return items, res
}

// reconciled reads what the ledger says of every stock item and fails if it disagrees with the
// balance or with the reservations.
func (w *world) reconciled(t *testing.T) int {
	t.Helper()
	n := 0
	for after := int64(0); ; {
		var f *runtime.SliceFuture[inventory.Reconciliation]
		if err := w.read(func(o inventory.Ops) {
			f = o.Reconcile(after, inventory.MaxPage)
		}); err != nil {
			t.Fatal(err)
		}
		rows := get(f.Get())(t)
		if len(rows) == 0 {
			return n
		}
		for _, r := range rows {
			if !inventory.Consistent(r) {
				t.Fatalf("the ledger and the balance of stock item %d disagree: %+v",
					r.StockItemID, r)
			}
		}
		n, after = n+len(rows), rows[len(rows)-1].StockItemID
	}
}

// ---- Inputs ----

// Lines are merged, bounded and canonical whatever order they come in.
func TestLinesAreValidatedAndMerged(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	for range 500 {
		n := 1 + r.IntN(30)
		in := make([]inventory.Line, n)
		sums := map[[2]int64]int64{}
		for i := range in {
			in[i] = inventory.Line{Variant: 1 + r.Int64N(5), Seller: 1 + r.Int64N(3),
				Quantity: 1 + r.Int64N(1000)}
			sums[[2]int64{in[i].Variant, in[i].Seller}] += in[i].Quantity
		}
		got, err := inventory.NewLines(in...)
		if err != nil {
			t.Fatal(err)
		}
		all := got.All()
		if got.Len() != len(sums) || len(all) != len(sums) {
			t.Fatalf("%d lines for %d distinct (variant, seller)", got.Len(), len(sums))
		}
		for _, l := range all {
			if sums[[2]int64{l.Variant, l.Seller}] != l.Quantity {
				t.Fatalf("%+v: merged quantity is not the sum of the input", l)
			}
		}
		if !slices.IsSortedFunc(all, func(a, b inventory.Line) int {
			return cmp.Or(cmp.Compare(a.Variant, b.Variant), cmp.Compare(a.Seller, b.Seller))
		}) {
			t.Fatalf("lines are not canonical: %+v", all)
		}
		all[0].Quantity = -1 // All hands out a copy
		if got.All()[0].Quantity == -1 {
			t.Fatal("All exposes the lines")
		}
	}
	over := make([]inventory.Line, inventory.MaxLines+1)
	for i := range over {
		over[i] = inventory.Line{Variant: int64(i + 1), Seller: 1, Quantity: 1}
	}
	maxQ := int64(inventory.MaxQuantity)
	for name, ls := range map[string][]inventory.Line{
		"none": nil, "too many": over, "variant 0": {{0, 1, 1}}, "seller 0": {{1, 0, 1}},
		"quantity 0": {{1, 1, 0}}, "negative": {{1, 1, -4}}, "too much": {{1, 1, maxQ + 1}},
		"merged too much": {{1, 1, maxQ}, {1, 1, 1}},
	} {
		if _, err := inventory.NewLines(ls...); !errors.Is(err, inventory.ErrBad) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := inventory.NewHolder(""); !errors.Is(err, inventory.ErrBad) {
		t.Errorf("an empty holder: %v", err)
	}
	long := string(make([]rune, inventory.MaxHolderLength+1))
	if _, err := inventory.NewHolder(long); !errors.Is(err, inventory.ErrBad) {
		t.Errorf("a long holder: %v", err)
	}
	w := newWorld(t, 1)
	w.write(func(o inventory.Ops) {
		for _, n := range []int{0, -1, inventory.MaxLines + 1} {
			if _, err := o.Commit("h", n); !errors.Is(err, inventory.ErrBad) {
				t.Errorf("a commit of %d reservations: %v", n, err)
			}
		}
		long := string(make([]rune, inventory.MaxReferenceLength+1))
		for name, err := range map[string]error{
			"a long receipt reference":    second(o.Receive(lines(t, w.line(0, 0, 1)), long)),
			"a long adjustment reference": second(o.Adjust(1, 1, 1, long)),
			"an adjustment of nothing":    second(o.Adjust(1, 1, 0, "")),
			"a huge loss":                 second(o.Adjust(1, 1, -inventory.MaxQuantity-1, "")),
			"a huge find":                 second(o.Adjust(1, 1, inventory.MaxQuantity+1, "")),
			"a negative backorder":        second(o.SetBackorderLimit(1, 1, -1)),
			"a huge backorder": second(o.SetBackorderLimit(1, 1,
				inventory.MaxBackorderLimit+1)),
		} {
			if !errors.Is(err, inventory.ErrBad) {
				t.Errorf("%s: %v", name, err)
			}
		}
		for name, vs := range map[string][]int64{"none": nil, "zero": {0}, "many": make([]int64,
			inventory.MaxLines+1)} {
			if _, err := o.StockOf(vs); !errors.Is(err, inventory.ErrBad) {
				t.Errorf("a stock of %s: %v", name, err)
			}
		}
	})
	if _, ok := inventory.AsRefusal(errors.New("else")); ok {
		t.Error("an unrelated error is not a refusal")
	}
}

func second[A, B any](_ A, b B) B { return b }

// ---- The ledger and the balances ----

// model is what the stock should be, computed independently of the database from the same
// operations.
type model struct {
	items map[itemKey]*item
	res   []*reservation
}

func (m *model) active(h string, k itemKey) *reservation {
	for _, r := range m.res {
		if r.holder == h && r.item == k && r.status == "active" {
			return r
		}
	}
	return nil
}

// Whatever happens to the stock (receipts, counts, backorder limits, reservations, releases,
// shipments, expiries, accepted and refused), the ledger replays to the balances, the promise is
// the quantity of the active reservations, and each operation is refused exactly when the rules
// of the stock say so, leaving nothing behind.
func TestTheLedgerReplaysToTheBalances(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, 3)
			r := rand.New(rand.NewPCG(seed, 5))
			m := &model{items: map[itemKey]*item{}}
			base := time.Now().UTC().Truncate(time.Second)
			key := func() itemKey {
				return itemKey{w.variants[r.IntN(len(w.variants))],
					w.sellers[r.IntN(len(w.sellers))]}
			}
			holders := []string{"cart-1", "cart-2", "cart-3", "order-9"}
			for step := range 220 {
				name := ""
				switch op := r.IntN(8); op {
				case 0, 1: // receive
					var ls []inventory.Line
					for range 1 + r.IntN(3) {
						k := key()
						ls = append(ls, inventory.Line{Variant: k.variant, Seller: k.seller,
							Quantity: 1 + r.Int64N(5)})
					}
					name = fmt.Sprint("receive ", ls)
					merged := lines(t, ls...)
					if err := w.receiveErr(t, merged); err != nil {
						t.Fatalf("step %d %s: %v", step, name, err)
					}
					for _, l := range merged.All() {
						k := itemKey{l.Variant, l.Seller}
						if m.items[k] == nil {
							m.items[k] = new(item)
						}
						m.items[k].onHand += l.Quantity
					}
				case 2: // adjust
					k, delta := key(), r.Int64N(13)-6
					if delta == 0 {
						delta = 1
					}
					name = fmt.Sprint("adjust ", k, delta)
					it := m.items[k]
					want := it != nil && it.onHand+delta >= 0 &&
						it.reserved <= it.onHand+delta+it.limit
					err := w.adjust(t, k.variant, k.seller, delta)
					if want {
						it.onHand += delta
					}
					expect(t, step, name, err, want, inventory.AdjustRefused)
				case 3: // backorder limit
					k, limit := key(), r.Int64N(7)
					name = fmt.Sprint("backorder ", k, limit)
					it := m.items[k]
					want := it != nil && it.reserved <= it.onHand+limit
					err := w.backorder(t, k.variant, k.seller, limit)
					if want {
						it.limit = limit
					}
					expect(t, step, name, err, want, inventory.BackorderRefused)
				case 4, 5: // reserve
					h := holders[r.IntN(len(holders))]
					var ls []inventory.Line
					for range 1 + r.IntN(2) {
						k := key()
						ls = append(ls, inventory.Line{Variant: k.variant, Seller: k.seller,
							Quantity: 1 + r.Int64N(4)})
					}
					merged := lines(t, ls...)
					expires := base.Add(time.Duration(1+r.IntN(48)) * time.Hour)
					name = fmt.Sprint("reserve ", h, merged.All(), expires.Sub(base))
					want := true
					for _, l := range merged.All() {
						k := itemKey{l.Variant, l.Seller}
						it := m.items[k]
						if it == nil || m.active(h, k) != nil ||
							it.reserved+l.Quantity > it.onHand+it.limit {
							want = false
						}
					}
					err := w.reserve(h, expires, merged.All()...)
					if want {
						for _, l := range merged.All() {
							k := itemKey{l.Variant, l.Seller}
							m.items[k].reserved += l.Quantity
							m.res = append(m.res, &reservation{k, h, "active", l.Quantity, expires})
						}
					}
					if !want && err != nil && refusal(err) != inventory.OutOfStock &&
						refusal(err) != inventory.AlreadyHeld {
						t.Fatalf("step %d %s: %v", step, name, err)
					}
					if want != (err == nil) {
						t.Fatalf("step %d %s: refused=%v, the rules say refused=%v: %v", step, name,
							err != nil, !want, err)
					}
				case 6: // release or commit
					h := holders[r.IntN(len(holders))]
					commit := r.IntN(2) == 0
					var mine []*reservation
					for _, x := range m.res {
						if x.holder == h && x.status == "active" {
							mine = append(mine, x)
						}
					}
					n := max(1, len(mine)+r.IntN(2)) // sometimes one more than the holder has
					name = fmt.Sprint("settle ", h, " commit=", commit, " n=", n)
					settled, err := w.settle(t, h, commit, n)
					want := n == len(mine) && len(mine) > 0 || !commit
					if commit && want {
						for _, x := range mine {
							if m.items[x.item].onHand < x.qty {
								want = false
							}
						}
					}
					if want {
						for _, x := range mine {
							m.items[x.item].reserved -= x.qty
							if commit {
								m.items[x.item].onHand -= x.qty
								x.status = "committed"
							} else {
								x.status = "released"
							}
						}
						if err == nil && len(settled) != len(mine) {
							t.Fatalf("step %d %s: %d settled, want %d", step, name, len(settled),
								len(mine))
						}
					}
					if commit {
						expect(t, step, name, err, want, inventory.NothingToCommit)
					} else if err != nil {
						t.Fatalf("step %d %s: %v", step, name, err)
					}
				case 7: // expire
					due := base.Add(time.Duration(r.IntN(50)) * time.Hour)
					name = fmt.Sprint("expire due ", due.Sub(base))
					settled, err := w.expire(t, due, 1000)
					if err != nil {
						t.Fatalf("step %d %s: %v", step, name, err)
					}
					n := 0
					for _, x := range m.res {
						if x.status == "active" && !x.expires.After(due) {
							x.status = "expired"
							m.items[x.item].reserved -= x.qty
							n++
						}
					}
					if len(settled) != n {
						t.Fatalf("step %d %s: %d expired, want %d", step, name, len(settled), n)
					}
				}
				w.compare(t, step, name, m)
			}
			if n := w.reconciled(t); n != len(m.items) {
				t.Fatalf("%d stock items reconciled, want %d", n, len(m.items))
			}
		})
	}
}

func expect(t *testing.T, step int, name string, err error, want bool, refusal inventory.Refusal) {
	t.Helper()
	got, ok := inventory.AsRefusal(err)
	switch {
	case want && err != nil:
		t.Fatalf("step %d %s: %v, the rules say it applies", step, name, err)
	case !want && (err == nil || !ok || got != refusal):
		t.Fatalf("step %d %s: %v, the rules say refusal %v", step, name, err, refusal)
	}
}

// compare fails if the database holds anything else than the model says, ledger included.
func (w *world) compare(t *testing.T, step int, name string, m *model) {
	t.Helper()
	items, res := w.state(t)
	if len(items) != len(m.items) {
		t.Fatalf("step %d %s: %d stock items, want %d", step, name, len(items), len(m.items))
	}
	for k, want := range m.items {
		if items[k] != *want {
			t.Fatalf("step %d %s: stock %v is %+v, want %+v", step, name, k, items[k], *want)
		}
	}
	var want []reservation
	for _, r := range m.res {
		want = append(want, *r)
	}
	slices.SortFunc(want, func(a, b reservation) int {
		return cmp.Or(cmp.Compare(a.holder, b.holder), cmp.Compare(a.item.variant, b.item.variant),
			cmp.Compare(a.item.seller, b.item.seller), cmp.Compare(a.status, b.status),
			cmp.Compare(a.qty, b.qty))
	})
	if len(res) != len(want) {
		t.Fatalf("step %d %s: %d reservations, want %d", step, name, len(res), len(want))
	}
	for i := range res {
		if res[i].holder != want[i].holder || res[i].item != want[i].item ||
			res[i].status != want[i].status || res[i].qty != want[i].qty {
			t.Fatalf("step %d %s: reservation %d is %+v, want %+v", step, name, i, res[i], want[i])
		}
	}
	w.reconciled(t)
}
