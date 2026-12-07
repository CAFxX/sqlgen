package pricing_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing/internal/pricingdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// open is a pipeline of the module's generated package over the transaction, and its Flush.
func (w *world) open(tx *sql.Tx) (*runtime.Pipeline, func() error) {
	pl := pricingdb.New(w.app.SQL()).WithTx(tx).Pipeline(context.Background())
	return pl.Runtime(), pl.Flush
}

// race runs first's operations in a transaction that stays open, then second's in another one,
// which must wait for the first: the first is committed then, and race returns what became of the
// second (see testpg.Race).
func (w *world) race(t *testing.T, first, second func(*runtime.Pipeline)) error {
	t.Helper()
	return testpg.Race(t, w.app.SQL(), w.app, w.tenant, w.open, first, second)
}

// Rules that only the module's statements keep, against a writer held between its statements and
// its commit: the second must wait for the first, and then see what the first did. The held
// transaction is what makes each outcome certain; the same races run unheld in
// TestConcurrentPriceChangesTakeTurns and TestConcurrentRedemptionsRespectEveryLimit.
func TestWritesTakeTurnsWithTheWriteInFlight(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	redeemed := func(t *testing.T, c shopCoupon) int64 {
		t.Helper()
		return w.count(t, `SELECT redeemed_count FROM pricing.coupons WHERE tenant_id = $1
			AND id = $2`, int64(w.tenant), c.id)
	}
	redeem := func(c shopCoupon, party int64, reference string) func(*runtime.Pipeline) {
		ref := get(pricing.ParseCheckoutReference(reference))(t)
		return func(p *runtime.Pipeline) {
			pricing.In(p, w.tenant).Redeem(c.code, runtime.Val(party), ref)
		}
	}
	setPrice := func(listing, price int64) func(*runtime.Pipeline) {
		return func(p *runtime.Pipeline) { w.changePrice(p, listing, price) }
	}

	t.Run("a retry waits for the attempt it retries, and records nothing", func(t *testing.T) {
		party := w.shop.Party(t, "Alice")
		c := w.coupon(t, "WAITS", nil, 1, promo{})
		retry := redeem(c, party, "checkout-7")
		if err := w.race(t, retry, retry); err != nil {
			t.Fatalf("the retry: %v", err)
		}
		if n := redeemed(t, c); n != 1 {
			t.Fatalf("redeemed %d times", n)
		}
	})
	t.Run("the last use of a coupon goes to the first", func(t *testing.T) {
		alice, bob := w.shop.Party(t, "Alice"), w.shop.Party(t, "Bob")
		c := w.coupon(t, "LAST", ptr1(int64(1)), 1, promo{})
		err := w.race(t, redeem(c, alice, "checkout-1"), redeem(c, bob, "checkout-2"))
		if refusal(err) != pricing.CouponUnavailable {
			t.Fatalf("the second: %v", err)
		}
		if n := redeemed(t, c); n != 1 {
			t.Fatalf("redeemed %d times", n)
		}
	})
	t.Run("the last use of a party goes to the first", func(t *testing.T) {
		alice := w.shop.Party(t, "Alice")
		c := w.coupon(t, "ONCE", nil, 1, promo{})
		err := w.race(t, redeem(c, alice, "checkout-1"), redeem(c, alice, "checkout-2"))
		if refusal(err) != pricing.PartyLimitReached {
			t.Fatalf("the second: %v", err)
		}
		if n := redeemed(t, c); n != 1 {
			t.Fatalf("redeemed %d times", n)
		}
	})
	t.Run("a price change follows the one in flight", func(t *testing.T) {
		listing := w.listing(t)
		if err := w.race(t, setPrice(listing, 900), setPrice(listing, 800)); err != nil {
			t.Fatalf("the second change: %v", err)
		}
		h := w.history(t, listing)
		chain(t, h)
		if len(h) != 3 || h[0].PriceMinor != 800 || h[1].PriceMinor != 900 {
			t.Fatalf("history %+v", h)
		}
	})
	t.Run("a price change to the price in flight changes nothing", func(t *testing.T) {
		listing := w.listing(t)
		if err := w.race(t, setPrice(listing, 900), setPrice(listing, 900)); err != nil {
			t.Fatalf("the second change: %v", err)
		}
		if h := w.history(t, listing); len(h) != 2 || h[0].PriceMinor != 900 {
			t.Fatalf("history %+v", h)
		}
	})
}

// What follows a lock sees what the writer it waited for committed only when every statement takes
// a new snapshot: the writes that wait refuse any other isolation level, before their first lock.
func TestWritesRefuseSnapshotIsolation(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	party := w.shop.Party(t, "Alice")
	c := w.coupon(t, "ISOLATED", nil, 1, promo{})
	ref := get(pricing.ParseCheckoutReference("checkout-1"))(t)
	ops := map[string]func(*runtime.Pipeline){
		"FollowAskingPrices": func(p *runtime.Pipeline) { w.changePrice(p, listing, 500) },
		"Redeem": func(p *runtime.Pipeline) {
			pricing.In(p, w.tenant).Redeem(c.code, runtime.Val(party), ref)
		},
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
				op(p)
				err := flush()
				refused := platform.AssertionLabel(err) == pricing.RuleReadCommitted
				if want := isolation != sql.LevelReadCommitted; refused != want ||
					!want && err != nil {
					t.Errorf("the write: %v", err)
				}
			})
		}
	}
}

// Now is when the statement runs, not when its transaction began: a price changed in between is
// the price a read of now answers (a checkout reads its prices after waiting for locks).
func TestNowIsWhenTheStatementRuns(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	tx, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil) // its transaction has begun
	if err := w.setPrice(listing, 777); err != nil {
		t.Fatal(err)
	}
	p, flush := w.open(tx)
	quoted, err := pricing.In(p, w.tenant).Quote(pricing.Now(), []int64{listing})
	if err != nil {
		t.Fatal(err)
	}
	if err := flush(); err != nil {
		t.Fatal(err)
	}
	if q := get(quoted.Get())(t); len(q) != 1 || q[0].PriceMinor != 777 {
		t.Fatalf("now is %+v, want the price of 777 set after the transaction began", q)
	}
}
