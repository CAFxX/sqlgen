package inventory_test

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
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
	refs     atomic.Int64

	ownerOnce sync.Once
	ownerPool *sql.DB
}

// owner is a connection pool of the owner of the tables, opened once.
func (w *world) owner(t *testing.T) *sql.DB {
	w.ownerOnce.Do(func() { w.ownerPool = w.d.Open(t, platform.RoleOwner, false) })
	return w.ownerPool
}

func newWorld(t *testing.T, variants int) *world {
	t.Helper()
	return worldIn(t, testpg.Get(t), variants)
}

// ref is a reference nobody used before, for a receipt or an adjustment.
func (w *world) ref(what string) string { return fmt.Sprint(what, "-", w.refs.Add(1)) }

func worldIn(t *testing.T, d *testpg.DB, variants int) *world {
	t.Helper()
	shop := d.NewShop(t)
	app := d.Platform(t, platform.RoleApp)
	app.SQL().SetMaxOpenConns(4) // enough to race, few enough to leave the server's slots to others
	w := &world{d: d, shop: shop, app: app,
		tenant:  shop.Tenant,
		sellers: []int64{shop.Seller}}
	for _, o := range shop.Products(t, variants, 100) {
		w.variants = append(w.variants, o.Variant)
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
	return w.app.Write(context.Background(), w.tenant, func(p *sqlgen.Pipeline) error {
		queue(inventory.In(p, w.tenant))
		return nil
	})
}

func (w *world) read(queue func(o inventory.Ops)) error {
	return w.app.Read(context.Background(), w.tenant, func(p *sqlgen.Pipeline) error {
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
	return w.write(func(o inventory.Ops) { get(o.Receive(ls, w.ref("delivery")))(t) })
}

func (w *world) adjust(t *testing.T, variant, seller, delta int64) error {
	t.Helper()
	return w.write(func(o inventory.Ops) {
		get(o.Adjust(variant, seller, delta, w.ref("count")))(t)
	})
}

func (w *world) backorder(t *testing.T, variant, seller, limit int64) error {
	t.Helper()
	return w.write(func(o inventory.Ops) { get(o.SetBackorderLimit(variant, seller, limit))(t) })
}

// settle ships or releases the holder's reservations of the seller's items (a release also
// inventory.EverySeller) and returns the ids.
func (w *world) settle(t *testing.T, h string, commit bool,
	seller int64) ([]inventory.Settled, error) {
	t.Helper()
	var f *sqlgen.SliceFuture[inventory.Settled]
	err := w.write(func(o inventory.Ops) {
		if commit {
			f = get(o.Commit(holder(t, h).Query(), seller))(t)
		} else {
			f = o.Release(holder(t, h).Query(), seller)
		}
	})
	if err != nil {
		return nil, err
	}
	return f.Get()
}

func (w *world) expire(t *testing.T, limit int) ([]inventory.Settled, error) {
	t.Helper()
	var f *sqlgen.SliceFuture[inventory.Settled]
	if err := w.write(func(o inventory.Ops) { f = o.ExpireDue(limit) }); err != nil {
		return nil, err
	}
	return f.Get()
}

// age makes the active reservations of the holders expire an hour ago (or as long ago as ago says,
// for a holder named in it): the owner of the tables does what no statement of the module does.
func (w *world) age(t *testing.T, holders ...string) {
	t.Helper()
	ago := map[string]time.Duration{}
	for _, h := range holders {
		ago[h] = time.Hour
	}
	w.ageBy(t, ago)
}

func (w *world) ageBy(t *testing.T, ago map[string]time.Duration) {
	t.Helper()
	w.asOwner(t, func(exec func(string, ...any)) {
		for h, d := range ago {
			exec(`UPDATE inventory.reservations SET
				expires_at = now() - make_interval(secs => $3),
				created_at = now() - make_interval(secs => $3) - interval '1 hour'
				WHERE tenant_id = $1 AND holder = $2 AND status IN ('active', 'confirmed')`,
				int64(w.tenant), h,
				d.Seconds())
		}
	})
}

// asOwner runs the statements as the owner of the tables, scoped to the tenant, in a transaction
// that it commits: what no statement of the module does.
func (w *world) asOwner(t *testing.T, statements func(exec func(query string, args ...any))) {
	t.Helper()
	tx, err := w.owner(t).Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	exec(`SELECT set_config('app.tenant_id', $1, true)`, fmt.Sprint(int64(w.tenant)))
	statements(exec)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (w *world) reserve(h string, life time.Duration, ls ...inventory.Line) error {
	hh, err := inventory.NewHolder(h)
	if err != nil {
		return err
	}
	l, err := inventory.NewLines(ls...)
	if err != nil {
		return err
	}
	var bad error
	if err := w.write(func(o inventory.Ops) {
		_, bad = o.Reserve(hh, life, inventory.Given(l))
	}); err != nil {
		return err
	}
	return bad
}

// soon is a life a test's hold does not outlive.
func (w *world) soon() time.Duration { return time.Hour }

// given is the lines as Reserve takes them.
func given(t *testing.T, ls ...inventory.Line) sqlgen.Query {
	t.Helper()
	return inventory.Given(lines(t, ls...))
}

type itemKey struct{ variant, seller int64 }

type item struct{ onHand, reserved, limit int64 }

type reservation struct {
	item   itemKey
	holder string
	status string
	qty    int64
	due    bool // in the model only: expired, and not yet ended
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
		var expires time.Time
		if err := rows.Scan(&r.item.variant, &r.item.seller, &r.holder, &r.status, &r.qty,
			&expires); err != nil {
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
		var f *sqlgen.SliceFuture[inventory.Reconciliation]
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
		if len(all) != len(sums) {
			t.Fatalf("%d lines for %d distinct (variant, seller)", len(all), len(sums))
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
	for _, n := range []int64{0, -1, inventory.MaxLines + 1} {
		err := w.write(func(o inventory.Ops) {
			o.Confirm(inventory.Holder("h").Query(), sqlgen.Val(n))
		})
		if r, _ := inventory.AsRefusal(err); r != inventory.NothingToConfirm {
			t.Errorf("a confirmation of %d reservations: %v", n, err)
		}
	}
	w.write(func(o inventory.Ops) {
		long := string(make([]rune, inventory.MaxReferenceLength+1))
		for name, err := range map[string]error{
			"a long receipt reference":    second(o.Receive(lines(t, w.line(0, 0, 1)), long)),
			"a long adjustment reference": second(o.Adjust(1, 1, 1, long)),
			"a receipt without reference": second(o.Receive(lines(t, w.line(0, 0, 1)), "")),
			"a count without reference":   second(o.Adjust(1, 1, 1, "")),
			"an adjustment of nothing":    second(o.Adjust(1, 1, 0, "c")),
			"a huge loss":                 second(o.Adjust(1, 1, -inventory.MaxQuantity-1, "c")),
			"a huge find":                 second(o.Adjust(1, 1, inventory.MaxQuantity+1, "c")),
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

// open reports whether the reservation still promises its units: held or confirmed.
func (r *reservation) open() bool { return r.status == "active" || r.status == "confirmed" }

// holds is the reservation of the holder on the item that still promises it (neither ended nor
// expired).
func (m *model) holds(h string, k itemKey) *reservation {
	for _, r := range m.res {
		if r.holder == h && r.item == k && r.open() && !r.due {
			return r
		}
	}
	return nil
}

// end ends the reservation as the status says, giving its promise back.
func (m *model) end(r *reservation, status string) {
	r.status = status
	m.items[r.item].reserved -= r.qty
	if status == "committed" {
		m.items[r.item].onHand -= r.qty
	}
}

// Whatever happens to the stock (receipts, counts, backorder limits, reservations, confirmations,
// releases, shipments, expiries, accepted and refused), the ledger replays to the balances, the
// promise is the quantity of the reservations held or confirmed, and each operation is refused
// exactly when the rules of the stock say so, leaving nothing behind.
func TestTheLedgerReplaysToTheBalances(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, 3)
			r := rand.New(rand.NewPCG(seed, 5))
			m := &model{items: map[itemKey]*item{}}
			key := func() itemKey {
				return itemKey{w.variants[r.IntN(len(w.variants))],
					w.sellers[r.IntN(len(w.sellers))]}
			}
			holders := []string{"cart-1", "cart-2", "cart-3", "order-9"}
			confirmed := 0
			for step := range 240 {
				name := ""
				switch op := r.IntN(11); op {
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
					life := time.Duration(1+r.IntN(48)) * time.Hour
					name = fmt.Sprint("reserve ", h, merged.All(), life)
					// the holds that ran out on these items end first, and count for nothing
					want := true
					for _, l := range merged.All() {
						k := itemKey{l.Variant, l.Seller}
						it := m.items[k]
						if it == nil {
							want = false
							continue
						}
						room := it.onHand + it.limit - it.reserved
						for _, x := range m.res {
							if x.item == k && x.status == "active" && x.due {
								room += x.qty
							}
						}
						if m.holds(h, k) != nil || l.Quantity > room {
							want = false
						}
					}
					err := w.reserve(h, life, merged.All()...)
					if want {
						for _, l := range merged.All() {
							k := itemKey{l.Variant, l.Seller}
							for _, x := range m.res {
								if x.item == k && x.status == "active" && x.due {
									m.end(x, "expired")
								}
							}
							m.items[k].reserved += l.Quantity
							m.res = append(m.res, &reservation{item: k, holder: h, status: "active",
								qty: l.Quantity})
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
				case 6: // release or commit, of one seller's or (a release) of all
					h := holders[r.IntN(len(holders))]
					commit := r.IntN(2) == 0
					seller := w.sellers[r.IntN(len(w.sellers))]
					if !commit && r.IntN(2) == 0 {
						seller = inventory.EverySeller
					}
					var mine, holding []*reservation // all the open ones, those not expired
					for _, x := range m.res {
						if x.holder == h && x.open() &&
							(seller == inventory.EverySeller || x.item.seller == seller) {
							mine = append(mine, x)
							if !x.due {
								holding = append(holding, x)
							}
						}
					}
					name = fmt.Sprint("settle ", h, " commit=", commit, " seller=", seller)
					settled, err := w.settle(t, h, commit, seller)
					want, ended, status := true, mine, "released"
					if commit {
						// a shipment is all the holder has there, or none
						want, ended, status = len(mine) > 0 && len(holding) == len(mine), mine,
							"committed"
						for _, x := range holding {
							if m.items[x.item].onHand < x.qty {
								want = false
							}
						}
					}
					if want {
						for _, x := range ended {
							m.end(x, status)
						}
						if err == nil && len(settled) != len(ended) {
							t.Fatalf("step %d %s: %d settled, want %d", step, name, len(settled),
								len(ended))
						}
					}
					if commit {
						expect(t, step, name, err, want, inventory.NothingToCommit)
					} else if err != nil {
						t.Fatalf("step %d %s: %v", step, name, err)
					}
				case 10: // confirm
					h := holders[r.IntN(len(holders))]
					var holding []*reservation
					for _, x := range m.res {
						if x.holder == h && x.status == "active" && !x.due {
							holding = append(holding, x)
						}
					}
					n := max(1, len(holding)+r.IntN(4)/3)
					name = fmt.Sprint("confirm ", h, " n=", n)
					want := n == len(holding)
					err := w.write(func(o inventory.Ops) {
						o.Confirm(holder(t, h).Query(), sqlgen.Val(int64(n)))
					})
					if want {
						for _, x := range holding {
							x.status = "confirmed"
							confirmed++
						}
					}
					expect(t, step, name, err, want, inventory.NothingToConfirm)
				case 7, 9: // a holder's holds run out of time (a confirmed one does not)
					h := holders[r.IntN(len(holders))]
					name = fmt.Sprint("age ", h)
					w.age(t, h)
					for _, x := range m.res {
						if x.holder == h && x.status == "active" {
							x.due = true
						}
					}
				case 8: // the sweep
					name = "expire"
					settled, err := w.expire(t, 1000)
					if err != nil {
						t.Fatalf("step %d %s: %v", step, name, err)
					}
					n := 0
					for _, x := range m.res {
						if x.status == "active" && x.due {
							m.end(x, "expired")
							n++
						}
					}
					if len(settled) != n {
						t.Fatalf("step %d %s: %d expired, want %d", step, name, len(settled), n)
					}
				}
				w.compare(t, step, name, m)
			}
			if confirmed == 0 {
				t.Fatal("nothing was confirmed")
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

// compare fails if the database holds anything else than the model says, and (every eighth step,
// and at the end of the run: what it replays is the whole ledger) if the ledger does not replay to
// the balances.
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
	if step%8 == 0 {
		w.reconciled(t)
	}
}
