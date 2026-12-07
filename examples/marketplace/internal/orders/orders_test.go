package orders_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders/internal/ordersdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// The checkout itself is the application's use case: internal/app tests it with the modules it
// composes. These are the module's own rules.

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

func get[T any](v T, err error) func(testing.TB) T {
	return func(tb testing.TB) T {
		tb.Helper()
		if err != nil {
			tb.Fatal(err)
		}
		return v
	}
}

// An amount is what an order can cost: 0 to MaxDueMinor minor units of a currency code.
func TestMoneyIsWhatAnOrderCanCost(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		minor    int64
		currency string
	}{{-1, "EUR"}, {orders.MaxDueMinor + 1, "EUR"}, {1, ""}, {1, "eur"}, {1, "EURO"}, {1, "E1R"}} {
		if _, err := orders.NewMoney(c.minor, c.currency); !errors.Is(err, orders.ErrBad) {
			t.Errorf("%+v: %v", c, err)
		}
	}
	for _, minor := range []int64{0, orders.MaxDueMinor} {
		m := get(orders.NewMoney(minor, "JPY"))(t)
		if m.Minor() != minor || m.Currency() != "JPY" || m.String() != fmt.Sprint(minor, " JPY") {
			t.Errorf("%d: %v", minor, m)
		}
	}
}

// A request is what can be stored and compared: a key the database's CHECK accepts, a revision a
// cart can have, an amount; two requests under one key are told apart by everything they ask.
func TestARequestIsWhatCanBeStored(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"", "-lead", ".lead", "a b", "é", "a/b",
		strings.Repeat("k", 65)} {
		if _, err := orders.ParseIdempotencyKey(key); !errors.Is(err, orders.ErrBad) {
			t.Errorf("key %q: %v", key, err)
		}
	}
	key := get(orders.ParseIdempotencyKey(strings.Repeat("k", 64)))(t)
	uuid := get(orders.ParseIdempotencyKey("0190a5b2-7c1e-7d3f-8a4b-123456789abc"))(t)
	eur := get(orders.NewMoney(1000, "EUR"))(t)
	for _, c := range []struct {
		key orders.IdempotencyKey
		rev int64
		due orders.Money
	}{{orders.IdempotencyKey{}, 1, eur}, {key, 0, eur}, {key, -1, eur}, {key, 1, orders.Money{}}} {
		if _, err := orders.NewRequest(c.key, c.rev, nil, c.due); !errors.Is(err, orders.ErrBad) {
			t.Errorf("request %+v: %v", c, err)
		}
	}
	code := get(pricing.ParseCouponCode("SAVE5"))(t)
	other := get(pricing.ParseCouponCode("SAVE50"))(t)
	requests := []orders.Request{
		get(orders.NewRequest(uuid, 1, nil, eur))(t),
		get(orders.NewRequest(uuid, 12, nil, eur))(t),
		get(orders.NewRequest(uuid, 1, &code, eur))(t),
		get(orders.NewRequest(uuid, 1, &other, eur))(t),
		get(orders.NewRequest(uuid, 1, nil, get(orders.NewMoney(1001, "EUR"))(t)))(t),
		get(orders.NewRequest(uuid, 1, nil, get(orders.NewMoney(1000, "USD"))(t)))(t),
		get(orders.NewRequest(key, 1, nil, eur))(t), // the key is not part of what is compared
	}
	last := len(requests) - 1
	for i, a := range requests {
		order := orders.Order{Fingerprint: orders.FingerprintOf(a)}
		for j, b := range requests {
			if same := i == j || i+j == last && (i == 0 || j == 0); b.PlacedBy(order) != same {
				t.Errorf("request %d placed by the order of %d: %v", j, i, !same)
			}
		}
	}
	// the request keeps its own copy of the coupon, and hands out copies
	r := get(orders.NewRequest(uuid, 1, &code, eur))(t)
	code = other
	*r.Coupon() = other
	if c := r.Coupon(); c == nil || *c != "SAVE5" {
		t.Fatalf("the request's coupon is %v", c)
	}
	if c := requests[0].Coupon(); c != nil {
		t.Fatalf("a request without a coupon has %q", *c)
	}
}

// A placement sells only what the checkout holds: a line that inventory holds less of for the
// checkout's holder than the cart asks (as a listing unpublished when the reservation read the cart
// and republished before the placement would leave it) is Unorderable, and nothing is placed.
func TestAPlacementSellsOnlyWhatIsHeld(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	shop := d.NewShop(t)
	offer := shop.Offers(t, shop.Product(t, "Mug", 1000))[0]
	app := d.Platform(t, platform.RoleApp)
	write := func(queue func(p *runtime.Pipeline) error) error {
		return app.Write(context.Background(), shop.Tenant, queue)
	}
	lines := func(q int64) inventory.Lines {
		return get(inventory.NewLines(inventory.Line{Variant: offer.Variant, Seller: shop.Seller,
			Quantity: q}))(t)
	}
	if err := write(func(p *runtime.Pipeline) error {
		_, err := inventory.In(p, shop.Tenant).Receive(lines(10), "stock")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for name, held := range map[string]int64{"nothing": 0, "less": 1, "all": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			buyer := shop.Party(t, name)
			var revision *runtime.RowFuture[int64]
			var total *runtime.RowFuture[orders.CartTotal]
			if err := write(func(p *runtime.Pipeline) (err error) {
				revision, err = orders.In(p, shop.Tenant).PutInCart(buyer, offer.Listing, 2)
				total = orders.In(p, shop.Tenant).CartTotal(buyer, nil)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			tt := get(total.Get())(t)
			due := get(orders.NewMoney(tt.TotalMinor, tt.Currency))(t)
			r := get(orders.NewRequest(get(orders.ParseIdempotencyKey("k"))(t),
				get(revision.Get())(t), nil, due))(t)
			var placed *runtime.RowFuture[*int64]
			err := write(func(p *runtime.Pipeline) error {
				placing := orders.In(p, shop.Tenant).Checkout(buyer, r)
				if held > 0 {
					if _, err := inventory.In(p, shop.Tenant).Reserve(placing.Holder(), time.Hour,
						inventory.Given(lines(held))); err != nil {
						return err
					}
				}
				placed = placing.Place()
				return nil
			})
			if held == 2 {
				if err != nil || get(placed.Get())(t) == nil {
					t.Fatalf("a held cart: %v", err)
				}
				return
			}
			if refusal, _ := orders.AsRefusal(err); refusal != orders.Unorderable {
				t.Fatalf("a cart held for %d of 2 units: %v", held, err)
			}
		})
	}
}

// An order and its history are a record: the roles of the application can add to them and never
// change or remove them.
func TestAnOrderIsARecord(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	for _, role := range []string{platform.RoleApp, platform.RoleOperator} {
		pool := d.Open(t, role, false)
		for _, table := range []string{"orders", "suborders", "order_lines", "order_events"} {
			for _, q := range []string{"UPDATE orders.%s SET tenant_id = 0",
				"DELETE FROM orders.%s", "TRUNCATE orders.%s"} {
				q := fmt.Sprintf(q, table)
				if _, err := pool.Exec(q); platform.SQLState(err) != "42501" {
					t.Errorf("%s as %s: %v", q, role, err)
				}
			}
		}
	}
}

// The guards of a checkout follow the lock of the cart, and must read what the writer they waited
// for committed: a checkout refuses any isolation but READ COMMITTED, before it locks anything.
func TestACheckoutRefusesSnapshotIsolation(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	shop := d.NewShop(t)
	buyer := shop.Party(t, "buyer")
	app := d.Platform(t, platform.RoleApp)
	r := get(orders.NewRequest(get(orders.ParseIdempotencyKey("k"))(t), 1, nil,
		get(orders.NewMoney(1, "EUR"))(t)))(t)
	for level, isolation := range map[string]sql.IsolationLevel{
		"read committed":  sql.LevelReadCommitted,
		"repeatable read": sql.LevelRepeatableRead,
		"serializable":    sql.LevelSerializable,
	} {
		t.Run(level, func(t *testing.T) {
			t.Parallel()
			tx, _ := testpg.BeginScoped(t, app.SQL(), shop.Tenant,
				&sql.TxOptions{Isolation: isolation})
			pl := ordersdb.New(app.SQL()).WithTx(tx).Pipeline(context.Background())
			orders.In(pl.Runtime(), shop.Tenant).Checkout(buyer, r)
			err := pl.Flush()
			want := orders.RuleReadCommitted
			if isolation == sql.LevelReadCommitted {
				want = "orders: the cart is as the buyer saw it" // the buyer has no cart
			}
			if got := platform.AssertionLabel(err); got != want {
				t.Fatalf("refused by %q (%v), want %q", got, err, want)
			}
		})
	}
}

// A checkout locks the cart before it reads it: a change of the cart in flight is waited for, and
// the checkout of the revision the buyer saw before it is refused (CartChanged), never one of lines
// the buyer did not see.
func TestACheckoutWaitsForAChangeOfTheCart(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	shop := d.NewShop(t)
	buyer := shop.Party(t, "buyer")
	listing := shop.Offers(t, shop.Product(t, "Mug", 1000))[0].Listing
	app := d.Platform(t, platform.RoleApp)
	var revision *runtime.RowFuture[int64]
	if err := app.Write(context.Background(), shop.Tenant, func(p *runtime.Pipeline) (err error) {
		revision, err = orders.In(p, shop.Tenant).PutInCart(buyer, listing, 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	r := get(orders.NewRequest(get(orders.ParseIdempotencyKey("k"))(t), get(revision.Get())(t),
		nil, get(orders.NewMoney(1000, "EUR"))(t)))(t)
	open := func(tx *sql.Tx) (*runtime.Pipeline, func() error) {
		pl := ordersdb.New(app.SQL()).WithTx(tx).Pipeline(context.Background())
		return pl.Runtime(), pl.Flush
	}
	err := testpg.Race(t, app.SQL(), app, shop.Tenant, open, func(p *runtime.Pipeline) {
		get(orders.In(p, shop.Tenant).PutInCart(buyer, listing, 2))(t)
	}, func(p *runtime.Pipeline) {
		orders.In(p, shop.Tenant).Checkout(buyer, r)
	})
	if refusal, _ := orders.AsRefusal(err); refusal != orders.CartChanged {
		t.Fatalf("a checkout of the cart changed under it: %v", err)
	}
}
