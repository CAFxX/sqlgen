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

// listing is a new listing at an asking price of 1000, its price since testpg.PricedSince.
func (w *world) listing(t *testing.T) int64 {
	t.Helper()
	product := w.shop.Product(t, fmt.Sprint("Lamp ", listings.Add(1)), 1000)
	return w.shop.Offers(t, product)[0].Listing
}

// endHistory ends the listing's open period at the instant at: from then on the listing has no
// price, a state no statement of the module leaves behind (a fixture's, or a bypassing writer's).
func (w *world) endHistory(t *testing.T, listing int64, at time.Time) {
	t.Helper()
	w.shop.Exec(t, `UPDATE pricing.listing_prices SET period = tstzrange(lower(period), $3, '[)')
		WHERE tenant_id = $1 AND listing_id = $2 AND upper_inf(period)`, w.tenant, listing, at)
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

// The price at any time is the one of the period that contains it, and there is none when no
// period does (a quote has no row): for histories of any shape (gaps, open or closed at the end),
// as a plain oracle says.
func TestPriceAtAnyTime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	r := rand.New(rand.NewPCG(3, 4))
	base := time.Now().UTC().Truncate(time.Second).Add(-300 * time.Hour)
	w.endHistory(t, listing, base)

	type period struct {
		from, to time.Time // to is the zero time for an open period
		price    int64
	}
	periods := []period{{from: testpg.PricedSince, to: base, price: 1000}}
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

	oracle := func(at time.Time) (int64, bool) {
		for _, p := range periods {
			if !at.Before(p.from) && (p.to.IsZero() || at.Before(p.to)) {
				return p.price, true
			}
		}
		return 0, false
	}
	probes := []time.Time{testpg.PricedSince.Add(-time.Microsecond), base.Add(-time.Hour),
		time.Now()}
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
		price, priced := oracle(at)
		quoted := len(rows) == 1 && rows[0].PriceMinor == price && rows[0].PayableMinor == price
		if priced != quoted || !priced && len(rows) != 0 {
			t.Fatalf("at %v: %+v, want a price of %d (%v)", at, rows, price, priced)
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
	prices := []int64{1000} // of the periods, oldest first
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

// A price takes effect when it is set, and setting the price in force again changes nothing (a
// retry is harmless).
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
		t.Fatal("a new listing is not at its asking price")
	}
	for range 2 { // the second is a retry
		if err := w.setPrice(listing, 900); err != nil {
			t.Fatal(err)
		}
		h := w.history(t, listing)
		if len(h) != 2 || h[0].ValidTo != nil || h[0].PriceMinor != 900 || h[1].PriceMinor != 1000 {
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
	if len(h) != 3 || h[1].ValidTo == nil || !h[1].ValidTo.Equal(h[0].ValidFrom) ||
		h[0].PriceMinor != 800 || h[1].PriceMinor != 900 || priceNow() != 800 {
		t.Fatalf("history %+v", h)
	}
	if err := w.setPrice(listing, 800); err != nil || len(w.history(t, listing)) != 3 {
		t.Fatalf("the price in force again: %v", err)
	}
}

// A change takes effect when it is made, not when its transaction began: a quote taken in between,
// at an instant before the change, reads the old price, and so does the history once the change
// has committed. The instants between the change and its commit are the exception: the new period
// starts at the change and is seen from the commit, so a quote taken then reads the old price and
// the same quote after the commit the new one (the price at those instants is rewritten; the
// window is as long as the transaction stays open after the change).
func TestAPriceTakesEffectWhenTheChangeIsMade(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	tx, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil) // its now() is fixed here
	var between time.Time
	if err := w.shop.DB().QueryRow(`SELECT clock_timestamp()`).Scan(&between); err != nil {
		t.Fatal(err)
	}
	if got := w.quote(t, between, listing)[0].PriceMinor; got != 1000 {
		t.Fatalf("before the change: %d", got)
	}
	p, flush := w.open(tx)
	w.changePrice(p, listing, 2000)
	if err := flush(); err != nil {
		t.Fatal(err)
	}
	var window time.Time
	if err := w.shop.DB().QueryRow(`SELECT clock_timestamp()`).Scan(&window); err != nil {
		t.Fatal(err)
	}
	if got := w.quote(t, window, listing)[0].PriceMinor; got != 1000 {
		t.Fatalf("before the commit, after the change: %d", got)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := w.quote(t, between, listing)[0].PriceMinor; got != 1000 {
		t.Fatalf("the price at %v was quoted 1000 then, and is %d now", between, got)
	}
	if got := w.quote(t, window, listing)[0].PriceMinor; got != 2000 {
		t.Fatalf("the price at %v was quoted 1000 before the commit, and is %d now", window, got)
	}
}

// A price change that cannot be made is refused as a whole, and leaves the asking price and the
// history as they were: one the listing refuses, and one the history refuses after the asking
// price was written (the listing has a period that a bypassing writer opened in the future, which
// is not ended, since nothing is written into the future, and not dropped silently).
func TestPriceChangesAreRefusedWholesale(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	if err := w.setPrice(listing, 900); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour)
	w.endHistory(t, listing, future)
	w.shop.Exec(t, `INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
		VALUES ($1, $2, tstzrange($3, NULL, '[)'), 950)`, w.tenant, listing, future)
	before := w.history(t, listing)
	err := w.setPrice(listing, -1)
	if platform.Constraint(err) != "listings_price_minor_check" {
		t.Errorf("a negative price: %v", err)
	}
	if err := w.setPrice(listing+1_000_000, 5); platform.AssertionLabel(err) != "change price" {
		t.Errorf("an unknown listing: %v", err)
	}
	// a change the history refuses after the asking price was written
	if err := w.setPrice(listing, 700); refusal(err) != pricing.PriceOverlaps {
		t.Errorf("a change before a period of the future: %v", err)
	}
	if asking := w.count(t, `SELECT price_minor FROM sellers.listings WHERE tenant_id = $1
		AND id = $2`, int64(w.tenant), listing); asking != 900 {
		t.Errorf("the asking price is %d after the refused changes", asking)
	}
	same := func(a, b pricing.PricePeriod) bool {
		return a.ValidFrom.Equal(b.ValidFrom) && a.PriceMinor == b.PriceMinor &&
			(a.ValidTo == nil) == (b.ValidTo == nil)
	}
	if after := w.history(t, listing); !slices.EqualFunc(before, after, same) {
		t.Fatalf("refused changes altered the history: %+v then %+v", before, after)
	}
}

// A change follows one that committed after its transaction began (whichever of the two began
// first), and one made earlier in its transaction: it is made after either, so it ends the period
// there, at its own instant.
func TestAChangeFollowsTheChangesBeforeIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	older, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil)
	newer, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil)
	for i, tx := range []*sql.Tx{newer, older} {
		p, flush := w.open(tx)
		w.changePrice(p, listing, int64(1500+100*i))
		if err := flush(); err != nil {
			t.Fatalf("change %d: %v", i, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.write(func(_ pricing.Ops, p *runtime.Pipeline) {
		w.changePrice(p, listing, 700)
		w.changePrice(p, listing, 600)
	}); err != nil {
		t.Fatalf("two changes in one transaction: %v", err)
	}
	h := w.history(t, listing)
	prices := []int64{}
	for _, p := range h {
		prices = append(prices, p.PriceMinor)
	}
	if !slices.Equal(prices, []int64{600, 700, 1600, 1500, 1000}) {
		t.Fatalf("prices %v", prices)
	}
	chain(t, h)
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
		AND listing_id = $2`, int64(w.tenant), listing); n != 3 {
		t.Fatalf("%d periods left after the refused changes, want 3", n)
	}
}

// Periods are proper whatever the writer: this is what the constraints say.
func TestPeriodsAreProperInTheDatabase(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	w.endHistory(t, listing, testpg.PricedSince.Add(time.Hour))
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
		// not refused: that periods do not overlap is the statements' rule (FollowAskingPrices)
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

// Of any number of changes of one listing at once, each is made in turn, after the one before,
// and the history stays one chain with a period for each.
func TestConcurrentPriceChangesTakeTurns(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	listing := w.listing(t)
	w.endHistory(t, listing, time.Now().Add(-time.Hour))
	const changes = 6
	for round := range 2 { // the first finds no period open, the second one
		for i, err := range testpg.Together(changes, func(i int) error {
			return w.setPrice(listing, int64(100*(round+1)+i))
		}) {
			if err != nil {
				t.Errorf("round %d: change %d failed with %v", round, i, err)
			}
		}
		h := w.history(t, listing)
		if len(h) != 1+changes*(round+1) {
			t.Fatalf("round %d: %d periods", round, len(h))
		}
		chain(t, h[:len(h)-1]) // the oldest, ended above, is not followed by the next
	}
}
