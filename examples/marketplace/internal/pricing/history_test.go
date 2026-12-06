package pricing_test

import (
	"database/sql"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// ---- Price history ----

var listings atomic.Int64

// listing is a new listing at an asking price of 1000.
func (w *world) listing(t *testing.T) int64 {
	t.Helper()
	product := w.shop.Product(t, fmt.Sprint("Lamp ", listings.Add(1)), 1000)
	return w.shop.Offers(t, product)[0].Listing
}

func (w *world) history(t *testing.T, listing int64) []pricing.PricePeriod {
	t.Helper()
	var f *runtime.SliceFuture[pricing.PricePeriod]
	if err := w.read(func(o pricing.Ops) { f = o.PriceHistory(listing, 1000) }); err != nil {
		t.Fatal(err)
	}
	return get(f.Get())(t)
}

// chain checks that history (latest first) is one contiguous chain of periods that ends open.
func chain(t *testing.T, history []pricing.PricePeriod) {
	t.Helper()
	for i, p := range history {
		if (i == 0) != (p.ValidTo == nil) {
			t.Fatalf("period %d ends at %v: only the latest is open", i, p.ValidTo)
		}
		if i > 0 && !history[i-1].ValidFrom.Equal(*p.ValidTo) {
			t.Fatalf("period %d ends at %v, the next starts at %v", i, p.ValidTo,
				history[i-1].ValidFrom)
		}
	}
}

// The price at any time is the one of the period that contains it, the asking price when none does:
// for histories of any shape (gaps, open or closed at the end), as a plain oracle says.
func TestPriceAtAnyTime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	r := rand.New(rand.NewPCG(3, 4))
	base := time.Now().UTC().Truncate(time.Second).Add(-300 * time.Hour)

	type period struct {
		from, to time.Time // to is the zero time for an open period
		price    int64
	}
	var periods []period
	at := base
	for i := range 12 {
		p := period{from: at.Add(time.Duration(1+r.IntN(20)) * time.Hour), price: r.Int64N(5000)}
		if i < 11 {
			p.to = p.from.Add(time.Duration(1+r.IntN(20)) * time.Hour) // a gap may follow
		}
		var to any
		if !p.to.IsZero() {
			to = p.to
			at = p.to
		}
		w.shop.Exec(t, `INSERT INTO pricing.listing_prices (tenant_id, listing_id, period,
				price_minor) VALUES ($1, $2, tstzrange($3, $4, '[)'), $5)`,
			w.tenant, listing, p.from, to, p.price)
		periods = append(periods, p)
	}
	stored := w.history(t, listing)
	if len(stored) != len(periods) {
		t.Fatalf("%d periods stored, %d read", len(periods), len(stored))
	}

	oracle := func(at time.Time) int64 {
		for _, p := range periods {
			if !at.Before(p.from) && (p.to.IsZero() || at.Before(p.to)) {
				return p.price
			}
		}
		return 1000 // the asking price, which pricing does not change
	}
	probes := []time.Time{base.Add(-time.Hour), time.Now()}
	for _, p := range periods {
		probes = append(probes, p.from, p.from.Add(-time.Microsecond))
		if !p.to.IsZero() {
			probes = append(probes, p.to, p.to.Add(-time.Microsecond))
		}
	}
	for range 40 {
		probes = append(probes,
			base.Add(time.Duration(r.Int64N(int64(310*time.Hour)))).Truncate(time.Microsecond))
	}
	for _, at := range probes {
		rows := w.quote(t, at, listing)
		if len(rows) != 1 || rows[0].PriceMinor != oracle(at) ||
			rows[0].PayableMinor != oracle(at) {
			t.Fatalf("at %v: %+v, want a price of %d", at, rows, oracle(at))
		}
	}
}

// Whatever sequence of changes a listing's price goes through, one at a time, the history is one
// contiguous chain with a period per change of price (setting the price in force is no change),
// and the price at each instant a period began is its own, the one before at the instant before.
func TestChangesFormAChain(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	r := rand.New(rand.NewPCG(5, 6))
	var prices []int64 // of the periods, oldest first
	for range 15 {
		price := int64(700 + 100*r.IntN(3)) // few values: repeats are no-ops
		if err := w.setPrice(listing, price); err != nil {
			t.Fatal(err)
		}
		if len(prices) == 0 || prices[len(prices)-1] != price {
			prices = append(prices, price)
		}
	}
	history := w.history(t, listing)
	if len(history) != len(prices) {
		t.Fatalf("%d periods for the prices %v", len(history), prices)
	}
	chain(t, history)
	for i, p := range history { // latest first
		if p.PriceMinor != prices[len(prices)-1-i] {
			t.Fatalf("period %d is %d, want %d", i, p.PriceMinor, prices[len(prices)-1-i])
		}
		if got := w.quote(t, p.ValidFrom, listing)[0].PriceMinor; got != p.PriceMinor {
			t.Fatalf("at the start of period %d: %d, want %d", i, got, p.PriceMinor)
		}
		if i+1 < len(history) {
			before := w.quote(t, p.ValidFrom.Add(-time.Microsecond), listing)[0].PriceMinor
			if before != history[i+1].PriceMinor {
				t.Fatalf("just before period %d: %d, want %d", i, before, history[i+1].PriceMinor)
			}
		}
	}
}

// A price takes effect when it is set. Setting the price in force again changes nothing (a retry
// is harmless), and a change in a pipeline that has already opened a period at this instant is
// refused rather than dropped.
func TestAPriceTakesEffectWhenItIsSet(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	// the price in force by the database's clock, which sets the periods (the test's may differ)
	priceNow := func() int64 {
		var now time.Time
		if err := w.shop.DB().QueryRow(`SELECT clock_timestamp()`).Scan(&now); err != nil {
			t.Fatal(err)
		}
		return w.quote(t, now, listing)[0].PriceMinor
	}
	if priceNow() != 1000 {
		t.Fatal("a listing without history is at its asking price")
	}
	for range 2 { // the second is a retry
		if err := w.setPrice(listing, 900); err != nil {
			t.Fatal(err)
		}
		h := w.history(t, listing)
		if len(h) != 1 || h[0].ValidTo != nil || h[0].PriceMinor != 900 {
			t.Fatalf("history %+v", h)
		}
	}
	if priceNow() != 900 {
		t.Fatalf("the price in force is %d", priceNow())
	}
	if err := w.setPrice(listing, 800); err != nil {
		t.Fatal(err)
	}
	h := w.history(t, listing)
	if len(h) != 2 || h[1].ValidTo == nil || !h[1].ValidTo.Equal(h[0].ValidFrom) ||
		h[0].PriceMinor != 800 || h[1].PriceMinor != 900 || priceNow() != 800 {
		t.Fatalf("history %+v", h)
	}
	if err := w.setPrice(listing, 800); err != nil || len(w.history(t, listing)) != 2 {
		t.Fatalf("the price in force again: %v", err)
	}
	// two different prices at one instant: the second cannot be dropped silently
	err := w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
		o.SetPrice(runtime.Val(listing), 700)
		o.SetPrice(runtime.Val(listing), 600)
	})
	if refusal(err) != pricing.PriceOverlaps {
		t.Fatalf("two changes at one instant: %v", err)
	}
	if priceNow() != 800 || len(w.history(t, listing)) != 2 {
		t.Fatal("the refused pipeline changed the history")
	}
}

// A price change that the history cannot hold is refused as a whole, and leaves it as it was.
func TestPriceChangesAreRefusedWholesale(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	if err := w.setPrice(listing, 900); err != nil {
		t.Fatal(err)
	}
	before := w.history(t, listing)
	err := w.setPrice(listing, -1)
	if platform.Constraint(err) != "listing_prices_price_minor_check" {
		t.Errorf("a negative price: %v", err)
	}
	if err := w.setPrice(listing+1_000_000, 5); platform.SQLState(err) != "23503" {
		t.Errorf("an unknown listing: %v", err)
	}
	same := func(a, b pricing.PricePeriod) bool {
		return a.ValidFrom.Equal(b.ValidFrom) && a.PriceMinor == b.PriceMinor &&
			(a.ValidTo == nil) == (b.ValidTo == nil)
	}
	if after := w.history(t, listing); !slices.EqualFunc(before, after, same) {
		t.Fatalf("refused changes altered the history: %+v then %+v", before, after)
	}
}

// The roles of the application can add a period and change only the end of one, never a price, a
// listing or a start, and cannot remove one: privileges, whatever statement is run. (The owner of
// the tables is not bound by them; nobody who is not the owner or a superuser gets around them.)
func TestHistoryIsProtectedByPrivileges(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	for _, price := range []int64{900, 800} {
		if err := w.setPrice(listing, price); err != nil {
			t.Fatal(err)
		}
	}
	const table = `pricing.listing_prices`
	roles := []string{platform.RoleApp, platform.RoleOperator}
	pools := map[string]*sql.DB{}
	for _, role := range roles {
		pools[role] = w.d.Open(t, role, false)
	}
	for name, c := range map[string]struct {
		sql    string
		denied bool
	}{
		"a changed price":   {`UPDATE ` + table + ` SET price_minor = 1 WHERE false`, true},
		"a changed listing": {`UPDATE ` + table + ` SET listing_id = 1 WHERE false`, true},
		"a changed tenant":  {`UPDATE ` + table + ` SET tenant_id = 1 WHERE false`, true},
		"a deletion":        {`DELETE FROM ` + table + ` WHERE false`, true},
		"a truncation":      {`TRUNCATE ` + table, true},
		"a changed period":  {`UPDATE ` + table + ` SET period = period WHERE false`, false},
	} {
		for _, role := range roles {
			_, err := pools[role].Exec(c.sql)
			denied := platform.SQLState(err) == "42501"
			if denied != c.denied || !denied && err != nil {
				t.Errorf("%s as %s: %v", name, role, err)
			}
		}
	}
	if n := w.count(t, `SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1
		AND listing_id = $2`, int64(w.tenant), listing); n != 2 {
		t.Fatalf("%d periods left after the refused changes, want 2", n)
	}
}

// Periods are proper whatever the writer: this is what the constraints say.
func TestPeriodsAreProperInTheDatabase(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	w.shop.Exec(t, `INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
		VALUES ($1, $2, '[2020-01-01,2021-01-01)', 1)`, w.tenant, listing)
	const improper = "listing_prices_period_is_proper"
	const secondOpen = "listing_prices_one_open"
	for name, c := range map[string]struct{ period, constraint string }{
		"an empty period":              {`'empty'`, improper},
		"a period from the beginning":  {`'(,)'`, improper},
		"a period from before":         {`'(,2030-01-01)'`, improper},
		"a period excluding its start": {`'(2021-01-01,2022-01-01)'`, improper},
		"a period including its end":   {`'[2021-01-01,2022-01-01]'`, improper},
		"a proper closed period":       {`'[2019-01-01,2020-01-01)'`, ""},
		"a proper open period":         {`'[2021-01-01,)'`, ""},
		// not refused: that periods do not overlap is the statements' rule (see SetPrice)
		"a bypassing writer's overlap": {`'[2020-06-01,2020-07-01)'`, ""},
	} {
		err := w.d.AsOwner(t, w.tenant, `INSERT INTO pricing.listing_prices (tenant_id, listing_id,
			period, price_minor) VALUES ($1, $2, `+c.period+`, 1)`, int64(w.tenant), listing)
		if got := platform.Constraint(err); got != c.constraint || got == "" && err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// a listing has one open period at most (the loop's inserts were rolled back)
	w.shop.Exec(t, `INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
		VALUES ($1, $2, '[2021-01-01,)', 1)`, w.tenant, listing)
	err := w.d.AsOwner(t, w.tenant, `INSERT INTO pricing.listing_prices (tenant_id, listing_id,
		period, price_minor) VALUES ($1, $2, '[2023-01-01,)', 1)`, int64(w.tenant), listing)
	if got := platform.Constraint(err); got != secondOpen {
		t.Errorf("a second open period: %v", err)
	}
}

// Of any number of changes of one listing at once, each is made or refused whole (as
// PriceOverlaps), at least one is made, and the history stays one chain.
func TestConcurrentPriceChangesTakeTurns(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	for round := range 2 { // the first finds no period open, the second one
		won := 0
		for i, err := range testpg.Together(6, func(i int) error {
			return w.setPrice(listing, int64(100*(round+1)+i))
		}) {
			switch {
			case err == nil:
				won++
			case refusal(err) != pricing.PriceOverlaps:
				t.Errorf("round %d: a loser %d failed with %v", round, i, err)
			}
		}
		if won == 0 {
			t.Fatalf("round %d: no change was made", round)
		}
		chain(t, w.history(t, listing))
	}
}
