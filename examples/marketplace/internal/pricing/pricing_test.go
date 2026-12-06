package pricing_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// world is a marketplace of a test's own, with the application's pool on it.
type world struct {
	d      *testpg.DB
	shop   *testpg.Shop
	app    *platform.DB
	tenant platform.TenantID
}

func newWorld(t *testing.T) *world {
	t.Helper()
	d := testpg.Get(t)
	shop := d.NewShop(t)
	app := d.Platform(t, platform.RoleApp)
	app.SQL().SetMaxOpenConns(4) // enough to race, few enough to leave the server's slots to others
	return &world{d, shop, app, shop.Tenant}
}

// write queues what queue says on the tenant's pipeline and commits it, or returns why it did not.
func (w *world) write(queue func(o pricing.Ops, p *runtime.Pipeline)) error {
	return w.app.Write(context.Background(), w.tenant, func(p *runtime.Pipeline) error {
		queue(pricing.In(p, w.tenant), p)
		return nil
	})
}

func (w *world) read(queue func(o pricing.Ops)) error {
	return w.app.Read(context.Background(), w.tenant, func(p *runtime.Pipeline) error {
		queue(pricing.In(p, w.tenant))
		return nil
	})
}

func (w *world) quote(t *testing.T, at time.Time, listings ...int64) []pricing.Quoted {
	t.Helper()
	var f *runtime.SliceFuture[pricing.Quoted]
	if err := w.read(func(o pricing.Ops) {
		var err error
		if f, err = o.Quote(at, listings); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := f.Get()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func (w *world) setPrice(listing, price int64, from time.Time) error {
	return w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
		o.SetPrice(runtime.Val(listing), price, from)
	})
}

// count runs a query that returns one number as the control plane.
func (w *world) count(t *testing.T, query string, args ...any) (n int64) {
	t.Helper()
	if err := w.shop.DB().QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// get is the value of a call that returns one and an error, failing the test on the error:
// get(f(x))(t).
func get[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func refusal(err error) pricing.Refusal {
	r, _ := pricing.AsRefusal(err)
	return r
}

// ---- Discounts ----

// What a promotion takes off is never more than the price, never negative, grows with the price,
// and Go and the database say the same of every case (one definition of the arithmetic).
func TestDiscountAgreesWithTheDatabase(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	db := d.Open(t, platform.RoleOperator, false)
	r := rand.New(rand.NewPCG(7, 7))
	var kinds []string
	var bps []int32
	var amounts, prices, want []int64
	price := func() int64 {
		switch r.IntN(4) {
		case 0:
			return r.Int64N(100)
		case 1:
			return r.Int64N(1_000_000)
		case 2:
			return r.Int64N(math.MaxInt64)
		}
		return math.MaxInt64 - r.Int64N(3)
	}
	for range 3000 {
		var disc pricing.Discount
		var kind string
		b, a := int32(1), int64(1)
		if r.IntN(2) == 0 {
			b = int32(1 + r.IntN(10000))
			if r.IntN(10) == 0 {
				b = 10000
			}
			disc, kind = get(pricing.Percent(b))(t), pricing.KindPercent
		} else {
			a = 1 + r.Int64N(1<<(1+r.IntN(62)))
			disc, kind = get(pricing.Fixed(a))(t), pricing.KindFixed
		}
		p := price()
		got := disc.Of(p)
		if got < 0 || got > p {
			t.Fatalf("%s %d/%d on %d takes off %d", kind, b, a, p, got)
		}
		if kind == pricing.KindPercent && b == 10000 && got != p {
			t.Fatalf("all of %d is %d", p, got)
		}
		if more := disc.Of(p / 2); more > got {
			t.Fatalf("%s %d/%d: %d takes off %d, half of it %d", kind, b, a, p, got, more)
		}
		kinds, bps, amounts, prices, want = append(kinds, kind), append(bps, b),
			append(amounts, a), append(prices, p), append(want, got)
	}
	rows, err := db.Query(`SELECT pricing.discount(k, b, a, p) FROM unnest($1::text[], $2::int[],
		$3::bigint[], $4::bigint[]) WITH ORDINALITY AS t(k, b, a, p, n) ORDER BY n`,
		kinds, bps, amounts, prices)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for i := 0; rows.Next(); i++ {
		var got int64
		if err := rows.Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want[i] {
			t.Fatalf("%s %d/%d on %d: Go takes off %d, the database %d", kinds[i], bps[i],
				amounts[i], prices[i], want[i], got)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if neg := get(pricing.Fixed(5))(t).Of(-3); neg != 0 {
		t.Fatalf("a negative price has a discount of %d", neg)
	}
	if zero := (pricing.Discount{}).Of(100); zero != 0 {
		t.Fatalf("the zero discount takes off %d", zero)
	}
}

// Values that no promotion, coupon or window can be made of are refused where they enter.
func TestConstructorsRefuseWhatCannotBeStored(t *testing.T) {
	t.Parallel()
	now := time.Now()
	one, zero := int64(1), int64(0)
	seller := int64(-1)
	d := get(pricing.Percent(500))(t)
	w := get(pricing.NewWindow(now, nil))(t)
	code := get(pricing.ParseCouponCode("save10"))(t)
	for name, err := range map[string]error{
		"0 bps":            second(pricing.Percent(0)),
		"10001 bps":        second(pricing.Percent(10001)),
		"fixed 0":          second(pricing.Fixed(0)),
		"no window start":  second(pricing.NewWindow(time.Time{}, nil)),
		"empty window":     second(pricing.NewWindow(now, &now)),
		"backwards window": second(pricing.NewWindow(now, ptr1(now.Add(-time.Hour)))),
		"empty name":       second(pricing.NewPromotion("", d, w, nil, false)),
		"long name": second(pricing.NewPromotion(string(make([]byte, 101)), d, w, nil,
			false)),
		"no discount":       second(pricing.NewPromotion("x", pricing.Discount{}, w, nil, false)),
		"no window":         second(pricing.NewPromotion("x", d, pricing.Window{}, nil, false)),
		"seller -1":         second(pricing.NewPromotion("x", d, w, &seller, false)),
		"coupon lowercase":  second(pricing.NewCoupon("abc", nil, 1)),
		"coupon short":      second(pricing.NewCoupon("AB", nil, 1)),
		"coupon 0 in all":   second(pricing.NewCoupon(code, &zero, 1)),
		"coupon 0 per":      second(pricing.NewCoupon(code, nil, 0)),
		"code with a space": second(pricing.ParseCouponCode("SAVE 10")),
		"code too long":     second(pricing.ParseCouponCode("A23456789012345678901234567890123")),
		"discount kind":     second(pricing.DiscountFrom("percent", nil, &one)),
		"discount both":     second(pricing.DiscountFrom("fixed", ptr1(int32(5)), &one)),
		"discount unknown":  second(pricing.DiscountFrom("free", nil, nil)),
	} {
		if !errors.Is(err, pricing.ErrBad) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if code != "SAVE10" {
		t.Errorf("a typed code is %q", code)
	}
	if d, err := pricing.DiscountFrom("percent", ptr1(int32(2500)), nil); err != nil ||
		d.Of(1000) != 250 {
		t.Errorf("DiscountFrom percent: %v, %v", d, err)
	}
	if d, err := pricing.DiscountFrom("fixed", nil, &one); err != nil || d.Of(5) != 1 {
		t.Errorf("DiscountFrom fixed: %v, %v", d, err)
	}
	if !w.Contains(now) || w.Contains(now.Add(-time.Nanosecond)) {
		t.Error("a window contains its start and nothing before it")
	}
	end := now.Add(time.Hour)
	closed := get(pricing.NewWindow(now, &end))(t)
	if closed.Contains(end) || !closed.Contains(end.Add(-time.Nanosecond)) {
		t.Error("a window excludes its end")
	}
}

func second[A, B any](_ A, b B) B { return b }

func ptr1[T any](v T) *T { return &v }

// ---- Price history ----

// Whatever sequence of changes a listing's price goes through, the history is one contiguous chain
// of periods, and the price at any time is the one of the latest change at or before it (the
// asking price before the first).
func TestPriceAtAnyTime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	product := w.shop.Product(t, "Lamp", 1000)
	listing := w.shop.Offers(t, product)[0].Listing
	r := rand.New(rand.NewPCG(3, 4))
	base := time.Now().UTC().Truncate(time.Second).Add(-300 * time.Hour)

	var changes []time.Time
	var prices []int64
	at := base
	for range 12 {
		at = at.Add(time.Duration(1+r.IntN(20)) * time.Hour)
		price := r.Int64N(5000)
		if err := w.setPrice(listing, price, at); err != nil {
			t.Fatalf("change at %v to %d: %v", at, price, err)
		}
		changes, prices = append(changes, at), append(prices, price)
	}

	var f *runtime.SliceFuture[pricing.PricePeriod]
	if err := w.read(func(o pricing.Ops) { f = o.PriceHistory(listing, 1000) }); err != nil {
		t.Fatal(err)
	}
	history := get(f.Get())(t)
	if len(history) != len(changes) {
		t.Fatalf("%d periods for %d changes", len(history), len(changes))
	}
	for i, p := range history { // latest first
		k := len(changes) - 1 - i
		if !p.ValidFrom.Equal(changes[k]) || p.PriceMinor != prices[k] {
			t.Fatalf("period %d is %v at %d, want %v at %d", k, p.ValidFrom, p.PriceMinor,
				changes[k], prices[k])
		}
		if (i == 0) != (p.ValidTo == nil) {
			t.Fatalf("period %d ends at %v: only the latest is open", k, p.ValidTo)
		}
		if i > 0 && !history[i-1].ValidFrom.Equal(*p.ValidTo) {
			t.Fatalf("period %d ends at %v, the next starts at %v", k, p.ValidTo,
				history[i-1].ValidFrom)
		}
	}

	oracle := func(at time.Time) int64 {
		price := int64(1000) // the asking price, which pricing does not change
		for i, c := range changes {
			if !c.After(at) {
				price = prices[i]
			}
		}
		return price
	}
	probes := []time.Time{base.Add(-time.Hour), changes[0], changes[0].Add(-time.Microsecond),
		time.Now(), changes[len(changes)-1]}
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

// A price change that the history cannot hold is refused as a whole, and leaves it as it was.
func TestPriceChangesAreRefusedWholesale(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	product := w.shop.Product(t, "Lamp", 1000)
	listing := w.shop.Offers(t, product)[0].Listing
	start := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Hour)
	if err := w.setPrice(listing, 900, start); err != nil {
		t.Fatal(err)
	}
	history := func() (rows []pricing.PricePeriod) {
		var f *runtime.SliceFuture[pricing.PricePeriod]
		if err := w.read(func(o pricing.Ops) { f = o.PriceHistory(listing, 10) }); err != nil {
			t.Fatal(err)
		}
		return get(f.Get())(t)
	}
	before := history()

	for name, c := range map[string]struct {
		from  time.Time
		price int64
		want  pricing.Refusal
	}{
		"at the start of the open period": {start, 800, pricing.PriceOverlaps},
		"before the start of the open period": {start.Add(-time.Hour), 800,
			pricing.PriceOverlaps},
		"in the future": {time.Now().Add(time.Hour), 800, pricing.PriceInTheFuture},
	} {
		err := w.setPrice(listing, c.price, c.from)
		if got, ok := pricing.AsRefusal(err); !ok || got != c.want {
			t.Errorf("%s: refusal %v (%v), want %v", name, got, err, c.want)
		}
	}
	if err := w.setPrice(listing, -1, start.Add(time.Hour)); platform.Constraint(err) !=
		"listing_prices_price_minor_check" {
		t.Errorf("a negative price: %v", err)
	}
	if err := w.setPrice(listing+1_000_000, 5, start.Add(time.Hour)); platform.SQLState(err) !=
		"23503" {
		t.Errorf("an unknown listing: %v", err)
	}
	if after := history(); !slices.EqualFunc(before, after, func(a, b pricing.PricePeriod) bool {
		return a.ValidFrom.Equal(b.ValidFrom) && a.PriceMinor == b.PriceMinor &&
			(a.ValidTo == nil) == (b.ValidTo == nil)
	}) {
		t.Fatalf("refused changes altered the history: %+v then %+v", before, after)
	}
	if _, ok := pricing.AsRefusal(errors.New("something else")); ok {
		t.Error("an unrelated error is not a refusal")
	}
}

// The database itself keeps periods apart and the history append-only, for any writer.
func TestHistoryIsProtectedInTheDatabase(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	product := w.shop.Product(t, "Lamp", 1000)
	listing := w.shop.Offers(t, product)[0].Listing
	start := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Hour)
	if err := w.setPrice(listing, 900, start); err != nil {
		t.Fatal(err)
	}
	if err := w.setPrice(listing, 800, start.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	tenant := int64(w.tenant)
	for name, c := range map[string]struct{ sql, constraint, state string }{
		"an overlapping period": {`INSERT INTO pricing.listing_prices (tenant_id, listing_id,
			period, price_minor)
			VALUES ($1, $2, tstzrange(now() - interval '1 hour', now()), 1)`,
			"listing_prices_do_not_overlap", ""},
		"an empty period": {`INSERT INTO pricing.listing_prices (tenant_id, listing_id, period,
			price_minor) VALUES ($1, $2, 'empty', 1)`, "listing_prices_period_is_proper", ""},
		"a period from the beginning of time": {`INSERT INTO pricing.listing_prices (tenant_id,
			listing_id, period, price_minor) VALUES ($1, $2, '(,)', 1)`,
			"listing_prices_period_is_proper", ""},
		"a changed price": {`UPDATE pricing.listing_prices SET price_minor = 1
			WHERE tenant_id = $1 AND listing_id = $2`, "", "42501"},
		"a reopened period": {`UPDATE pricing.listing_prices SET period = tstzrange(lower(period),
			NULL) WHERE tenant_id = $1 AND listing_id = $2 AND NOT upper_inf(period)`, "", "42501"},
		"a moved start": {`UPDATE pricing.listing_prices SET period = tstzrange(lower(period) -
			interval '1 minute', upper(period)) WHERE tenant_id = $1 AND listing_id = $2
			AND upper_inf(period)`, "", "42501"},
		"a deletion": {`DELETE FROM pricing.listing_prices WHERE tenant_id = $1
			AND listing_id = $2`, "", "42501"},
		"a truncation": {`TRUNCATE pricing.listing_prices`, "", "42501"},
	} {
		args := []any{tenant, listing}
		if c.sql == `TRUNCATE pricing.listing_prices` {
			args = nil
		}
		err := w.d.AsOwner(t, w.tenant, c.sql, args...)
		if c.constraint != "" && platform.Constraint(err) != c.constraint ||
			c.state != "" && platform.SQLState(err) != c.state {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := w.count(t, `SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1`,
		tenant); n != 2 {
		t.Fatalf("%d periods left after the refused changes, want 2", n)
	}
}

// Of any number of changes of one listing at one time, exactly one is made.
func TestConcurrentPriceChangesTakeTurns(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	product := w.shop.Product(t, "Lamp", 1000)
	listing := w.shop.Offers(t, product)[0].Listing
	start := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Hour)
	if err := w.setPrice(listing, 900, start); err != nil {
		t.Fatal(err)
	}
	change := start.Add(time.Hour)
	errs := testpg.Together(6, func(i int) error {
		return w.setPrice(listing, int64(100+i), change)
	})
	won := 0
	for _, err := range errs {
		switch {
		case err == nil:
			won++
		case refusal(err) != pricing.PriceOverlaps:
			t.Errorf("a loser failed with %v", err)
		}
	}
	if won != 1 {
		t.Fatalf("%d changes won, want 1", won)
	}
	if n := w.count(t, `SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1
		AND listing_id = $2 AND upper_inf(period)`, int64(w.tenant), listing); n != 1 {
		t.Fatalf("%d open periods", n)
	}
}

// ---- Promotions ----

type promo struct {
	d           pricing.Discount
	seller      *int64
	needsCoupon bool
	from, to    time.Time // to zero: no end
	ended       bool
	id          int64
}

func (w *world) promote(t *testing.T, name string, p *promo) {
	t.Helper()
	var end *time.Time
	if !p.to.IsZero() {
		end = &p.to
	}
	win := get(pricing.NewWindow(p.from, end))(t)
	spec := get(pricing.NewPromotion(name, p.d, win, p.seller, p.needsCoupon))(t)
	var f *runtime.RowFuture[int64]
	create := func(o pricing.Ops, _ *runtime.Pipeline) { f = o.CreatePromotion(spec) }
	if err := w.write(create); err != nil {
		t.Fatal(err)
	}
	p.id = get(f.Get())(t)
	if p.ended {
		end := func(o pricing.Ops, _ *runtime.Pipeline) { o.EndPromotion(p.id) }
		if err := w.write(end); err != nil {
			t.Fatal(err)
		}
	}
}

// What a buyer is offered without doing anything is the one promotion that takes the most off the
// price (the oldest on a tie) among those that apply by themselves, now, to the listing's seller or
// to all: whatever the promotions, the prices and the time, as an independent computation says.
func TestPricedOffersApplyTheBestAutomaticPromotion(t *testing.T) {
	t.Parallel()
	for seed := range uint64(6) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			r := rand.New(rand.NewPCG(seed, 99))
			other := w.shop.ID(t, `INSERT INTO sellers.sellers (tenant_id, party_id, slug, status)
				VALUES ($1, $2, 'other', 'active') RETURNING id`, int64(w.tenant),
				w.shop.Party(t, "Other seller"))
			product := w.shop.Product(t, "Lamp", 1000)
			variant := w.shop.Offers(t, product)[0].Variant
			second := w.shop.ID(t, `INSERT INTO sellers.listings (tenant_id, seller_id, variant_id,
					seller_sku, condition, price_minor, state, published_at)
				VALUES ($1, $2, $3, 'OTHER', 'new', 2000, 'published', now()) RETURNING id`,
				int64(w.tenant), other, variant)
			listings := map[int64]struct{ seller, price int64 }{
				w.shop.Offers(t, product)[0].Listing: {w.shop.Seller, 1000},
				second:                               {other, 2000},
			}
			now := time.Now().UTC().Truncate(time.Second)
			var promos []*promo
			automatic := 0
			for i := range 24 {
				p := &promo{from: now.Add(time.Duration(r.IntN(200)-100) * time.Hour),
					needsCoupon: r.IntN(4) == 0, ended: r.IntN(5) == 0}
				if p.needsCoupon || automatic < 18 {
					if !p.needsCoupon {
						automatic++
					}
				} else {
					p.needsCoupon = true
				}
				if r.IntN(2) == 0 {
					p.to = p.from.Add(time.Duration(1+r.IntN(150)) * time.Hour)
				}
				switch r.IntN(3) {
				case 0:
					p.seller = ptr1(w.shop.Seller)
				case 1:
					p.seller = ptr1(other)
				}
				if r.IntN(2) == 0 {
					p.d = get(pricing.Percent(int32(1 + r.IntN(10000))))(t)
				} else {
					p.d = get(pricing.Fixed(1 + r.Int64N(2500)))(t)
				}
				w.promote(t, fmt.Sprint("promotion ", i), p)
				promos = append(promos, p)
			}
			ids := make([]int64, 0, 2)
			for id := range listings {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			for k := range 8 {
				at := now.Add(time.Duration(r.IntN(260)-130) * time.Hour)
				if k == 0 {
					at = now
				}
				rows := w.quote(t, at, ids...)
				if len(rows) != len(ids) {
					t.Fatalf("%d rows for %d listings", len(rows), len(ids))
				}
				for i, row := range rows {
					l := listings[ids[i]]
					var best *promo
					var most int64
					for _, p := range promos {
						sellerOK := p.seller == nil || *p.seller == l.seller
						open := !at.Before(p.from) && (p.to.IsZero() || at.Before(p.to))
						if p.needsCoupon || p.ended || !sellerOK || !open {
							continue
						}
						if d := p.d.Of(l.price); best == nil || d > most {
							best, most = p, d
						}
					}
					var wantPromo *int64
					if best != nil {
						wantPromo = &best.id
					}
					if row.ListingID != ids[i] || row.PriceMinor != l.price ||
						row.DiscountMinor != most || row.PayableMinor != l.price-most ||
						!equalPtr(row.PromotionID, wantPromo) {
						t.Fatalf("at %v listing %d: %+v, want discount %d by %v", at, ids[i], row,
							most, wantPromo)
					}
				}
			}
		})
	}
}

func equalPtr(a, b *int64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }

// Only the listings on sale are priced, and a quote is bounded.
func TestQuoteOnlyPricesListingsOnSale(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	product := w.shop.Product(t, "Lamp", 1000, 2000)
	offers := w.shop.Offers(t, product)
	w.shop.Exec(t, `UPDATE sellers.listings SET state = 'paused' WHERE tenant_id = $1 AND id = $2`,
		int64(w.tenant), offers[1].Listing)
	rows := w.quote(t, time.Now(), offers[0].Listing, offers[1].Listing, 987654)
	if len(rows) != 1 || rows[0].ListingID != offers[0].Listing || rows[0].PriceMinor != 1000 {
		t.Fatalf("quote of a live, a paused and an unknown listing: %+v", rows)
	}
	w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
		for name, listings := range map[string][]int64{
			"none": nil, "too many": make([]int64, pricing.MaxQuoteListings+1), "zero": {0},
			"negative": {5, -1},
		} {
			if _, err := o.Quote(time.Now(), listings); !errors.Is(err, pricing.ErrBad) {
				t.Errorf("%s: %v", name, err)
			}
		}
	})
}

// Promotions are listed in pages, oldest first; ending one is idempotent; a marketplace has at most
// MaxAutomaticPromotions that apply by themselves, which the database enforces even when several
// transactions create the last ones together.
func TestPromotionsAreBounded(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	now := time.Now().UTC().Truncate(time.Second)
	fixed := get(pricing.Fixed(10))(t)
	make1 := func(needsCoupon bool) error {
		win := get(pricing.NewWindow(now, nil))(t)
		spec := get(pricing.NewPromotion("p", fixed, win, nil, needsCoupon))(t)
		return w.write(func(o pricing.Ops, _ *runtime.Pipeline) { o.CreatePromotion(spec) })
	}
	for range pricing.MaxAutomaticPromotions - 3 {
		if err := make1(false); err != nil {
			t.Fatal(err)
		}
	}
	for range 30 { // promotions that need a coupon are not bound
		if err := make1(true); err != nil {
			t.Fatal(err)
		}
	}
	errs := testpg.Together(6, func(int) error { return make1(false) })
	won := 0
	for _, err := range errs {
		switch {
		case err == nil:
			won++
		case refusal(err) != pricing.TooManyPromotions:
			t.Errorf("a loser failed with %v", err)
		}
	}
	if won != 3 {
		t.Fatalf("%d of 6 concurrent creators won the 3 places left, want 3", won)
	}
	if err := make1(false); refusal(err) != pricing.TooManyPromotions {
		t.Fatalf("a 21st promotion: %v", err)
	}

	var all []pricing.Promotion
	for after := int64(0); ; {
		var f *runtime.SliceFuture[pricing.Promotion]
		if err := w.read(func(o pricing.Ops) { f = o.Promotions(after, 7) }); err != nil {
			t.Fatal(err)
		}
		rows := get(f.Get())(t)
		if len(rows) == 0 {
			break
		}
		all, after = append(all, rows...), rows[len(rows)-1].ID
	}
	if len(all) != pricing.MaxAutomaticPromotions+30 {
		t.Fatalf("%d promotions listed", len(all))
	}
	if !slices.IsSortedFunc(all, func(a, b pricing.Promotion) int { return int(a.ID - b.ID) }) {
		t.Fatal("promotions are not listed oldest first")
	}
	first := all[0].ID
	var ended [2]*runtime.ExecFuture
	if err := w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
		ended[0], ended[1] = o.EndPromotion(first), o.EndPromotion(first)
	}); err != nil {
		t.Fatal(err)
	}
	if a, b := get(ended[0].RowsAffected())(t), get(ended[1].RowsAffected())(t); a != 1 || b != 0 {
		t.Fatalf("ending a promotion twice affected %d then %d rows", a, b)
	}
	if err := make1(false); err != nil {
		t.Fatalf("ending a promotion makes room for another: %v", err)
	}
}

// ---- Coupons and redemptions ----

type shopCoupon struct {
	code      pricing.CouponCode
	id        int64
	promotion int64
}

func (w *world) coupon(t *testing.T, code string, max *int64, perParty int32, p promo) shopCoupon {
	t.Helper()
	p.needsCoupon = true
	if p.from.IsZero() {
		p.from = time.Now().UTC().Add(-time.Hour)
	}
	if p.d == (pricing.Discount{}) {
		p.d = get(pricing.Percent(1000))(t)
	}
	w.promote(t, "coupon "+code, &p)
	c := shopCoupon{code: get(pricing.ParseCouponCode(code))(t), promotion: p.id}
	spec := get(pricing.NewCoupon(c.code, max, perParty))(t)
	var f *runtime.RowFuture[int64]
	if err := w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
		f = o.CreateCoupon(runtime.Val(p.id), spec)
	}); err != nil {
		t.Fatal(err)
	}
	c.id = get(f.Get())(t)
	return c
}

func (w *world) redeem(code pricing.CouponCode, party int64,
	reference string) (pricing.Terms, error) {
	var r pricing.Redemption
	if err := w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
		r = o.Redeem(code, runtime.Val(party), reference)
	}); err != nil {
		return pricing.Terms{}, err
	}
	_, terms, err := r.Get()
	return terms, err
}

// Redemptions are all or nothing: what makes a redemption fail leaves no trace, and the coupon's
// counter is the number of redemptions recorded.
func TestRedemptionRules(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	alice, bob, carol := w.shop.Party(t, "Alice"), w.shop.Party(t, "Bob"), w.shop.Party(t, "Carol")
	now := time.Now().UTC().Truncate(time.Second)
	three := int64(3)
	tenant := int64(w.tenant)
	consistent := func(c shopCoupon, want int64) {
		t.Helper()
		var f *runtime.RowFuture[pricing.Coupon]
		if err := w.read(func(o pricing.Ops) { f = o.Coupon(c.code) }); err != nil {
			t.Fatal(err)
		}
		got := get(f.Get())(t)
		rows := w.count(t, `SELECT count(*) FROM pricing.redemptions WHERE tenant_id = $1
			AND coupon_id = $2`, tenant, c.id)
		if got.RedeemedCount != want || rows != want {
			t.Fatalf("coupon %s: counter %d, %d redemptions recorded, want %d", c.code,
				got.RedeemedCount, rows, want)
		}
	}

	save := w.coupon(t, "SAVE10", &three, 1, promo{d: get(pricing.Fixed(250))(t)})
	terms, err := w.redeem(save.code, alice, "order-1")
	if err != nil || terms.PromotionID != save.promotion {
		t.Fatalf("redeem: %+v, %v", terms, err)
	}
	d, err := pricing.DiscountFrom(terms.Kind, terms.PercentBps, terms.AmountMinor)
	if err != nil || d.Of(1000) != 250 {
		t.Fatalf("the terms of the redeemed promotion: %v, %v", d, err)
	}
	consistent(save, 1)

	if _, err := w.redeem(save.code, alice, "order-2"); refusal(err) != pricing.PartyLimitReached {
		t.Fatalf("a second redemption by the same party: %v", err)
	}
	consistent(save, 1) // the failed claim did not count

	if _, err := w.redeem(save.code, bob, "order-1"); platform.SQLState(err) != "23505" {
		t.Fatalf("a reference used twice: %v", err)
	}
	consistent(save, 1)

	for _, party := range []struct {
		id  int64
		ref string
	}{{bob, "order-3"}, {carol, "order-4"}} {
		if _, err := w.redeem(save.code, party.id, party.ref); err != nil {
			t.Fatal(err)
		}
	}
	consistent(save, 3)
	dave := w.shop.Party(t, "Dave")
	if _, err := w.redeem(save.code, dave, "order-5"); refusal(err) != pricing.CouponUnavailable {
		t.Fatalf("a redemption past the limit: %v", err)
	}
	consistent(save, 3)

	t.Run("a coupon that cannot be used", func(t *testing.T) {
		for name, c := range map[string]struct {
			code string
			p    promo
			end  string
		}{
			"promotion ended":       {"ENDEDP", promo{ended: true}, ""},
			"promotion not started": {"LATER", promo{from: now.Add(time.Hour)}, ""},
			"promotion over": {"OVER", promo{from: now.Add(-3 * time.Hour),
				to: now.Add(-time.Hour)}, ""},
			"coupon ended": {"ENDEDC", promo{}, `UPDATE pricing.coupons SET status = 'ended'
				WHERE tenant_id = $1 AND id = $2`},
		} {
			coupon := w.coupon(t, c.code, nil, 1, c.p)
			if c.end != "" {
				w.shop.Exec(t, c.end, tenant, coupon.id)
			}
			_, err := w.redeem(coupon.code, alice, "x-"+c.code)
			if refusal(err) != pricing.CouponUnavailable {
				t.Errorf("%s: %v", name, err)
			}
			consistent(coupon, 0)
		}
		if _, err := w.redeem("NOSUCHCODE", alice, "x"); refusal(err) != pricing.CouponUnavailable {
			t.Errorf("an unknown code: %v", err)
		}
	})

	t.Run("a coupon belongs to a promotion that needs one", func(t *testing.T) {
		p := promo{d: get(pricing.Fixed(1))(t), from: now}
		w.promote(t, "automatic", &p)
		spec := get(pricing.NewCoupon("NOPE", nil, 1))(t)
		couponOf := func(promotion int64) error {
			return w.write(func(o pricing.Ops, _ *runtime.Pipeline) {
				o.CreateCoupon(runtime.Val(promotion), spec)
			})
		}
		err := couponOf(p.id)
		if platform.SQLState(err) != "23503" {
			t.Fatalf("a coupon of an automatic promotion: %v", err)
		}
		err = couponOf(save.promotion)
		if err != nil {
			t.Fatal(err)
		}
		err = couponOf(save.promotion)
		if platform.SQLState(err) != "23505" {
			t.Fatalf("a code used twice: %v", err)
		}
	})

	t.Run("redemptions are a record", func(t *testing.T) {
		app := w.d.Open(t, platform.RoleApp, false)
		for _, q := range []string{
			`UPDATE pricing.redemptions SET reference = 'x'`, `DELETE FROM pricing.redemptions`,
			`TRUNCATE pricing.redemptions`,
		} {
			if err := w.d.AsOwner(t, w.tenant, q); platform.SQLState(err) != "42501" {
				t.Errorf("%s as owner: %v", q, err)
			}
		}
		_, err := app.Exec(`UPDATE pricing.redemptions SET reference = 'x'`)
		if platform.SQLState(err) != "42501" {
			t.Errorf("an update as the application: %v", err)
		}
		consistent(save, 3)
		if err := w.d.AsOwner(t, w.tenant, `UPDATE pricing.coupons SET redeemed_count = 4
			WHERE tenant_id = $1 AND id = $2`, tenant, save.id); platform.Constraint(err) !=
			"coupons_redemptions_within_limit" {
			t.Errorf("a counter past the limit: %v", err)
		}
	})
}

// Of any number of buyers redeeming together, exactly as many succeed as the limits allow, and the
// counter equals the redemptions recorded.
func TestConcurrentRedemptionsRespectEveryLimit(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tenant := int64(w.tenant)
	parties := make([]int64, 8)
	for i := range parties {
		parties[i] = w.shop.Party(t, fmt.Sprint("buyer ", i))
	}
	verify := func(t *testing.T, c shopCoupon, wins int, perParty int) {
		t.Helper()
		counter := w.count(t, `SELECT redeemed_count FROM pricing.coupons WHERE tenant_id = $1
			AND id = $2`, tenant, c.id)
		rows := w.count(t, `SELECT count(*) FROM pricing.redemptions WHERE tenant_id = $1
			AND coupon_id = $2`, tenant, c.id)
		worst := w.count(t, `SELECT COALESCE(max(n), 0) FROM (SELECT count(*) AS n
			FROM pricing.redemptions WHERE tenant_id = $1 AND coupon_id = $2 GROUP BY party_id) x`,
			tenant, c.id)
		if counter != int64(wins) || rows != int64(wins) || worst > int64(perParty) {
			t.Fatalf("%d wins: counter %d, %d rows, one party redeemed %d times (limit %d)", wins,
				counter, rows, worst, perParty)
		}
	}
	tally := func(t *testing.T, errs []error, loses ...pricing.Refusal) (wins int) {
		t.Helper()
		for _, err := range errs {
			switch {
			case err == nil:
				wins++
			case !slices.Contains(loses, refusal(err)):
				t.Errorf("a loser failed with %v, want one of %v", err, loses)
			}
		}
		return wins
	}

	t.Run("one party, unlimited coupon", func(t *testing.T) {
		c := w.coupon(t, "ONEPARTY", nil, 1, promo{})
		errs := testpg.Together(12, func(i int) error {
			_, err := w.redeem(c.code, parties[0], fmt.Sprint("ref-", i))
			return err
		})
		if wins := tally(t, errs, pricing.PartyLimitReached); wins != 1 {
			t.Fatalf("%d of 12 redemptions by one party won, want 1", wins)
		}
		verify(t, c, 1, 1)
	})

	t.Run("many parties, scarce coupon", func(t *testing.T) {
		five := int64(5)
		c := w.coupon(t, "SCARCE", &five, 1, promo{})
		errs := testpg.Together(24, func(i int) error {
			_, err := w.redeem(c.code, parties[i%len(parties)], fmt.Sprint("ref-", i))
			return err
		})
		// 8 parties of one redemption each compete for 5: at most 8 can win, so exactly 5 do.
		if won := tally(t, errs, pricing.CouponUnavailable, pricing.PartyLimitReached); won != 5 {
			t.Fatalf("%d redemptions of a coupon of 5 won", won)
		}
		verify(t, c, 5, 1)
	})

	t.Run("both limits at once", func(t *testing.T) {
		six := int64(6)
		c := w.coupon(t, "BOTH", &six, 2, promo{})
		errs := testpg.Together(12, func(i int) error {
			_, err := w.redeem(c.code, parties[i%4], fmt.Sprint("ref-", i))
			return err
		})
		won := 0
		for _, err := range errs {
			switch {
			case err == nil:
				won++
			case refusal(err) != pricing.CouponUnavailable &&
				refusal(err) != pricing.PartyLimitReached:
				t.Errorf("a loser failed with %v", err)
			}
		}
		// Every attempt that fails does so because its party has 2 or the coupon is spent; 4
		// parties could win 8 > 6, so the coupon is always spent: exactly 6.
		if won != 6 {
			t.Fatalf("%d redemptions won, want 6", won)
		}
		verify(t, c, 6, 2)
	})
}

// The per-party limit is a constraint of the table, not only of the statements that respect it: two
// transactions that insert a party's redemptions by hand still take turns on the coupon and the
// second is refused.
func TestPartyLimitHoldsForAnyWriter(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	party := w.shop.Party(t, "Alice")
	c := w.coupon(t, "BYHAND", nil, 1, promo{})
	pool := w.d.Open(t, platform.RoleOperator, false)
	ctx := context.Background()
	insert := `INSERT INTO pricing.redemptions (tenant_id, coupon_id, party_id, reference)
		VALUES ($1, $2, $3, $4)`
	first, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Rollback()
	second, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Rollback()
	var pid int
	if err := second.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := first.ExecContext(ctx, insert, int64(w.tenant), c.id, party, "a"); err != nil {
		t.Fatal(err)
	}
	failed := make(chan error, 1)
	go func() {
		_, err := second.ExecContext(ctx, insert, int64(w.tenant), c.id, party, "b")
		failed <- err
	}()
	// the second insert waits for the coupon's lock, which the first holds until it commits
	deadline := time.Now().Add(10 * time.Second)
	for waiting := false; !waiting; {
		if time.Now().After(deadline) {
			t.Fatal("the second insert never waited for the coupon's lock")
		}
		select {
		case err := <-failed:
			t.Fatalf("the second insert did not wait for the first: %v", err)
		default:
		}
		if err := pool.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE pid = $1 AND wait_event_type = 'Lock')`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-failed; platform.Constraint(err) != "redemptions_within_party_limit" ||
		refusal(err) != pricing.PartyLimitReached {
		t.Fatalf("the second insert: %v", err)
	}
}

// Tenants are strangers: a code, a price history or a promotion of one is nothing to another, and
// a pipeline cannot write the rows of a tenant other than the one it is scoped to.
func TestTenantsAreStrangers(t *testing.T) {
	t.Parallel()
	a, b := newWorld(t), newWorld(t)
	party := a.shop.Party(t, "Alice")
	product := a.shop.Product(t, "Lamp", 1000)
	listing := a.shop.Offers(t, product)[0].Listing
	c := a.coupon(t, "SECRET", nil, 1, promo{})
	if err := a.setPrice(listing, 500, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	if _, err := b.redeem(c.code, party, "x"); refusal(err) != pricing.CouponUnavailable {
		t.Errorf("another tenant redeems a code: %v", err)
	}
	var f *runtime.SliceFuture[pricing.Promotion]
	var h *runtime.SliceFuture[pricing.PricePeriod]
	var g *runtime.RowFuture[pricing.Coupon]
	if err := b.read(func(o pricing.Ops) {
		f, h, g = o.Promotions(0, 100), o.PriceHistory(listing, 100), o.Coupon(c.code)
	}); err != nil {
		t.Fatal(err)
	}
	if rows := get(f.Get())(t); len(rows) != 0 {
		t.Errorf("another tenant lists %d promotions", len(rows))
	}
	if rows := get(h.Get())(t); len(rows) != 0 {
		t.Errorf("another tenant reads %d periods", len(rows))
	}
	if _, err := g.Get(); err == nil {
		t.Error("another tenant reads a coupon")
	}
	if rows := b.quote(t, time.Now(), listing); len(rows) != 0 {
		t.Errorf("another tenant quotes %d listings", len(rows))
	}
	// scoped to b, writing a's rows
	err := b.app.Write(context.Background(), b.tenant, func(p *runtime.Pipeline) error {
		pricing.In(p, a.tenant).SetPrice(runtime.Val(listing), 1, time.Now().Add(-time.Minute))
		return nil
	})
	if platform.SQLState(err) != "42501" && platform.SQLState(err) != "23503" {
		t.Errorf("writing another tenant's prices: %v", err)
	}
	if n := a.count(t, `SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1`,
		int64(a.tenant)); n != 1 {
		t.Errorf("%d periods after the refused write, want 1", n)
	}
}
