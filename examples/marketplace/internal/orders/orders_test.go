package orders_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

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

// A request is what can be stored and compared: a key the database's CHECK accepts, a revision a
// cart can have; two requests under one key are told apart by everything they ask.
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
	for _, c := range []struct {
		key orders.IdempotencyKey
		rev int64
	}{{orders.IdempotencyKey{}, 1}, {key, 0}, {key, -1}} {
		if _, err := orders.NewRequest(c.key, c.rev, nil); !errors.Is(err, orders.ErrBad) {
			t.Errorf("request %+v: %v", c, err)
		}
	}
	code := get(pricing.ParseCouponCode("SAVE5"))(t)
	other := get(pricing.ParseCouponCode("SAVE50"))(t)
	requests := []orders.Request{
		get(orders.NewRequest(uuid, 1, nil))(t),
		get(orders.NewRequest(uuid, 12, nil))(t),
		get(orders.NewRequest(uuid, 1, &code))(t),
		get(orders.NewRequest(uuid, 1, &other))(t),
		get(orders.NewRequest(key, 1, nil))(t), // the key is not part of what is compared
	}
	for i, a := range requests {
		order := orders.Order{Fingerprint: orders.FingerprintOf(a)}
		for j, b := range requests {
			if same := i == j || i+j == 4 && (i == 0 || j == 0); b.PlacedBy(order) != same {
				t.Errorf("request %d placed by the order of %d: %v", j, i, !same)
			}
		}
	}
	// the request keeps its own copy of the coupon
	r := get(orders.NewRequest(uuid, 1, &code))(t)
	code = other
	if c, ok := r.Coupon(); !ok || c != "SAVE5" {
		t.Fatalf("the request's coupon is %q", c)
	}
}

// A placement that finds nothing to place is a line that stopped being orderable after its guard
// read it (a race between two statements of the pipeline that no test can time): Unorderable, not
// an error.
func TestAPlacementRacedOutOfALineIsUnorderable(t *testing.T) {
	t.Parallel()
	placement := &runtime.AssertionError{Label: "orders: place the order"}
	err := &runtime.RolledBackError{Cause: placement}
	if r, ok := orders.AsRefusal(err); !ok || r != orders.Unorderable {
		t.Fatalf("%v is %v, %v", err, r, ok)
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
	r := get(orders.NewRequest(get(orders.ParseIdempotencyKey("k"))(t), 1, nil))(t)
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
		nil))(t)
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
