package pricing_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing/internal/pricingdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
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
	return worldOf(t, testpg.Get(t))
}

// worldOf is a marketplace of a test's own in the database d.
func worldOf(t *testing.T, d *testpg.DB) *world {
	t.Helper()
	shop := d.NewShop(t)
	app := d.Platform(t, platform.RoleApp)
	app.SQL().SetMaxOpenConns(4) // enough to race, few enough to leave the server's slots to others
	return &world{d, shop, app, shop.Tenant}
}

// write queues what queue says on the tenant's pipeline and commits it, or returns why it did not.
func (w *world) write(queue func(o pricing.Ops, p *sqlgen.Pipeline)) error {
	return w.app.Write(context.Background(), w.tenant, func(p *sqlgen.Pipeline) error {
		queue(pricing.In(p, w.tenant), p)
		return nil
	})
}

func (w *world) read(queue func(o pricing.Ops)) error {
	return w.app.Read(context.Background(), w.tenant, func(p *sqlgen.Pipeline) error {
		queue(pricing.In(p, w.tenant))
		return nil
	})
}

func (w *world) quote(t *testing.T, at time.Time, listings ...int64) []pricing.Quoted {
	t.Helper()
	var f *sqlgen.SliceFuture[pricing.Quoted]
	if err := w.read(func(o pricing.Ops) {
		var err error
		if f, err = o.Quote(pricing.At(at), listings); err != nil {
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

// changePrice queues a change of the listing's asking price, which the history follows, the way
// every writer of asking prices does (sellers.ChangePrice with pricing.FollowAskingPrices).
func (w *world) changePrice(p *sqlgen.Pipeline, listing, price int64) *sqlgen.ExecFuture {
	return sellers.In(p, w.tenant).ChangePrice(listing, price, pricing.FollowAskingPrices)
}

// setPrice changes the price as of the instant of the change, in a transaction of its own.
func (w *world) setPrice(listing, price int64) error {
	return w.write(func(_ pricing.Ops, p *sqlgen.Pipeline) { w.changePrice(p, listing, price) })
}

// endPromotion ends the promotion.
func (w *world) endPromotion(id int64) error {
	return w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) { o.EndPromotion(id) })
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

// What a promotion takes off is what an exact oracle says (a share of the price in basis points,
// rounded down, or an amount, never more than the price), at the edges of every range and at
// random, as a quote has it: prices, discounts and what is payable.
func TestTheQuoteTakesOffExactlyWhatTheOracleSays(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	type discount struct {
		d      pricing.Discount
		bps    int32 // of a share, else 0
		amount int64
	}
	oracle := func(d discount, price int64) int64 {
		if d.bps == 0 {
			return min(d.amount, price)
		}
		off := new(big.Int).Mul(big.NewInt(price), big.NewInt(int64(d.bps)))
		return off.Div(off, big.NewInt(10000)).Int64()
	}
	r := rand.New(rand.NewPCG(7, 7))
	prices := []int64{0, 1, 2, 3, 9, 99, 9999, 10000, 10001, 19999, 20001, 1 << 32, 1<<53 + 1,
		1<<62 - 1, 1 << 62, 1<<63 - 3, 1<<63 - 2, 1<<63 - 1}
	for range 60 {
		prices = append(prices, []int64{r.Int64N(100), r.Int64N(1_000_000), r.Int64N(math.MaxInt64),
			math.MaxInt64 - r.Int64N(3)}[r.IntN(4)])
	}
	var discounts []discount
	for _, bps := range []int32{1, 2, 3, 5000, 9999, 10000, int32(1 + r.IntN(10000))} {
		discounts = append(discounts, discount{d: get(pricing.Percent(bps))(t), bps: bps})
	}
	for _, amount := range []int64{1, 2, 10000, 1 << 40, 1<<63 - 1,
		1 + r.Int64N(1<<(1+r.IntN(62)))} {
		discounts = append(discounts, discount{d: get(pricing.Fixed(amount))(t), amount: amount})
	}
	// the price in force is the history's, which is not bounded as a listing's asking price is
	asking := make([]int64, len(prices))
	for i := range asking {
		asking[i] = 1000
	}
	offers := w.shop.Offers(t, w.shop.Product(t, "Priced", asking...))
	listings := make([]int64, len(offers))
	for i, o := range offers {
		listings[i] = o.Listing
	}
	from := time.Now().Add(-time.Hour)
	for _, l := range listings {
		w.endHistory(t, l, from)
	}
	w.shop.Exec(t, `INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
		SELECT $1, u.l, tstzrange($4, NULL), u.p
		FROM unnest($2::bigint[], $3::bigint[]) AS u(l, p)`, w.tenant, listings, prices, from)

	now := time.Now().UTC()
	win := get(pricing.NewWindow(now.Add(-time.Hour), nil))(t)
	for _, d := range discounts { // one promotion at a time: the best of one is itself
		spec := get(pricing.NewPromotion("p", d.d, win, nil, false))(t)
		var id *sqlgen.RowFuture[int64]
		create := func(o pricing.Ops, _ *sqlgen.Pipeline) { id = o.CreatePromotion(spec) }
		if err := w.write(create); err != nil {
			t.Fatal(err)
		}
		rows := w.quote(t, now, listings...)
		if len(rows) != len(prices) {
			t.Fatalf("%d of %d listings quoted", len(rows), len(prices))
		}
		for i, row := range rows { // by listing id: the order of the prices
			want := oracle(d, prices[i])
			if row.ListingID != listings[i] || row.PriceMinor != prices[i] ||
				row.DiscountMinor != want || row.PayableMinor != prices[i]-want {
				t.Fatalf("%+v of price %d: the quote takes off %d, want %d", d.d, prices[i],
					row.DiscountMinor, want)
			}
		}
		end := get(id.Get())(t)
		if err := w.endPromotion(end); err != nil {
			t.Fatal(err)
		}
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
		"no reference":      second(pricing.ParseCheckoutReference("")),
		"reference too long": second(pricing.ParseCheckoutReference(
			strings.Repeat("é", pricing.MaxReferenceLength+1))),
		"discount kind":    second(pricing.DiscountFrom("percent", nil, &one)),
		"discount both":    second(pricing.DiscountFrom("fixed", ptr1(int32(5)), &one)),
		"discount unknown": second(pricing.DiscountFrom("free", nil, nil)),
	} {
		if !errors.Is(err, pricing.ErrBad) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if ref := strings.Repeat("é", pricing.MaxReferenceLength); get(
		pricing.ParseCheckoutReference(ref))(t).String() != ref {
		t.Error("the longest reference")
	}
	if code != "SAVE10" {
		t.Errorf("a typed code is %q", code)
	}
	if d, err := pricing.DiscountFrom("percent", ptr1(int32(2500)), nil); err != nil ||
		d != get(pricing.Percent(2500))(t) {
		t.Errorf("DiscountFrom percent: %v, %v", d, err)
	}
	if d, err := pricing.DiscountFrom("fixed", nil, &one); err != nil ||
		d != get(pricing.Fixed(1))(t) {
		t.Errorf("DiscountFrom fixed: %v, %v", d, err)
	}
}

// The bound of a checkout reference is the database's (the CHECK of the column), and a reference
// that was not parsed (the zero value) is never sent.
func TestTheReferenceBoundIsTheDatabases(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var check string
	if err := w.shop.DB().QueryRow(`SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conrelid = 'pricing.redemptions'::regclass
		AND conname = 'redemptions_reference_check'`).Scan(&check); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("char_length(reference) <= %d)", pricing.MaxReferenceLength)
	if !strings.Contains(check, want) {
		t.Errorf("the database's bound is %s, want %s", check, want)
	}
	defer func() {
		if recover() == nil {
			t.Error("a redemption of the zero reference was queued")
		}
	}()
	p := pricingdb.New(w.app.SQL()).Pipeline(context.Background()) // never flushed
	pricing.In(p.Runtime(), w.tenant).Redeem("SAVE10", sqlgen.Val(int64(1)),
		pricing.CheckoutReference{})
}

func second[A, B any](_ A, b B) B { return b }

func ptr1[T any](v T) *T { return &v }

// ---- Promotions ----

type promo struct {
	d           pricing.Discount
	seller      *int64
	needsCoupon bool
	from, to    time.Time // to zero: no end
	ended       bool
	id          int64
	bps         int32 // of a percent promotion, else amount
	amount      int64
}

// off is what the promotion takes off a price (of a few thousand: no overflow here).
func (p *promo) off(price int64) int64 {
	if p.bps > 0 {
		return price * int64(p.bps) / 10000
	}
	return min(p.amount, price)
}

func (w *world) promote(t *testing.T, name string, p *promo) {
	t.Helper()
	var end *time.Time
	if !p.to.IsZero() {
		end = &p.to
	}
	win := get(pricing.NewWindow(p.from, end))(t)
	spec := get(pricing.NewPromotion(name, p.d, win, p.seller, p.needsCoupon))(t)
	var f *sqlgen.RowFuture[int64]
	create := func(o pricing.Ops, _ *sqlgen.Pipeline) { f = o.CreatePromotion(spec) }
	if err := w.write(create); err != nil {
		t.Fatal(err)
	}
	p.id = get(f.Get())(t)
	if p.ended {
		end := func(o pricing.Ops, _ *sqlgen.Pipeline) { o.EndPromotion(p.id) }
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
			second := w.shop.ID(t, `WITH l AS (
					INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku,
						condition, price_minor, state, published_at)
					VALUES ($1, $2, $3, 'OTHER', 'new', 2000, 'published', now())
					RETURNING id, price_minor
				), priced AS (
					INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
					SELECT $1, l.id, tstzrange($4, NULL), l.price_minor FROM l
				)
				SELECT id FROM l`, int64(w.tenant), other, variant, testpg.PricedSince)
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
					p.bps = int32(1 + r.IntN(10000))
					p.d = get(pricing.Percent(p.bps))(t)
				} else {
					p.amount = 1 + r.Int64N(2500)
					p.d = get(pricing.Fixed(p.amount))(t)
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
						if d := p.off(l.price); best == nil || d > most {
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
	w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
		ids := func(n int) []int64 {
			ids := make([]int64, n)
			for i := range ids {
				ids[i] = int64(i + 1)
			}
			return ids
		}
		for name, listings := range map[string][]int64{
			"none": nil, "too many": ids(pricing.MaxQuoteListings + 1), "zero": {0},
			"negative": {5, -1},
		} {
			if _, err := o.Quote(pricing.Now(), listings); !errors.Is(err, pricing.ErrBad) {
				t.Errorf("%s: %v", name, err)
			}
		}
		if _, err := o.Quote(pricing.Now(), ids(pricing.MaxQuoteListings)); err != nil {
			t.Errorf("as many as are allowed: %v", err)
		}
		if _, err := o.Quote(pricing.Now(), ids(1)); err != nil {
			t.Errorf("one: %v", err)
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
		return w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) { o.CreatePromotion(spec) })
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
		var f *sqlgen.SliceFuture[pricing.Promotion]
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
	var ended [2]*sqlgen.SliceFuture[int64]
	if err := w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
		ended[0], ended[1] = o.EndPromotion(first), o.EndPromotion(first)
	}); err != nil {
		t.Fatal(err)
	}
	if a, b := get(ended[0].Get())(t), get(ended[1].Get())(t); !slices.Equal(a, []int64{first}) ||
		len(b) != 0 {
		t.Fatalf("ending a promotion twice ended %v then %v", a, b)
	}
	if err := make1(false); err != nil {
		t.Fatalf("ending a promotion makes room for another: %v", err)
	}
	// ending one that needs a coupon makes none
	var withCoupon int64
	for _, p := range all {
		if p.NeedsCoupon {
			withCoupon = p.ID
			break
		}
	}
	if err := w.endPromotion(withCoupon); err != nil {
		t.Fatal(err)
	}
	if err := make1(false); refusal(err) != pricing.TooManyPromotions {
		t.Fatalf("ending a promotion that needs a coupon made room: %v", err)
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
	var f *sqlgen.RowFuture[int64]
	if err := w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
		f = o.CreateCoupon(sqlgen.Val(p.id), spec)
	}); err != nil {
		t.Fatal(err)
	}
	c.id = get(f.Get())(t)
	return c
}

func (w *world) redeem(code pricing.CouponCode, party int64,
	reference string) (pricing.Terms, error) {
	ref, err := pricing.ParseCheckoutReference(reference)
	if err != nil {
		return pricing.Terms{}, err
	}
	var terms *sqlgen.RowFuture[pricing.Terms]
	if err := w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
		o.Redeem(code, sqlgen.Val(party), ref)
		terms = o.RedeemedTerms(code, ref)
	}); err != nil {
		return pricing.Terms{}, err
	}
	return terms.Get()
}

// A redemption is inside its promotion's window by the clock of the redemption, not of the start of
// its transaction: a window that opened in between admits it.
func TestARedemptionIsTimedWhenItIsMade(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	party := w.shop.Party(t, "Alice")
	tx, _ := testpg.BeginScoped(t, w.app.SQL(), w.tenant, nil)
	var began time.Time
	if err := tx.QueryRow(`SELECT now()`).Scan(&began); err != nil {
		t.Fatal(err)
	}
	// opens after the transaction began and (being made after it) before the redemption
	c := w.coupon(t, "OPENED", nil, 1, promo{from: began.Add(time.Microsecond)})
	p, flush := w.open(tx)
	r := pricing.In(p, w.tenant).Redeem(c.code, sqlgen.Val(party),
		get(pricing.ParseCheckoutReference("checkout-1"))(t))
	if err := flush(); err != nil {
		t.Fatalf("a redemption inside the window: %v", err)
	}
	if _, err := r.Get(); err != nil {
		t.Fatal(err)
	}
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
		var f *sqlgen.RowFuture[pricing.Coupon]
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
	if err != nil || d != get(pricing.Fixed(250))(t) {
		t.Fatalf("the terms of the redeemed promotion: %v, %v", d, err)
	}
	consistent(save, 1)

	if _, err := w.redeem(save.code, alice, "order-2"); refusal(err) != pricing.PartyLimitReached {
		t.Fatalf("a second redemption by the same party: %v", err)
	}
	consistent(save, 1) // the failed claim did not count

	// a retry (the same party and reference) finds the redemption it made and counts nothing
	var first, again *sqlgen.RowFuture[int64]
	order1 := get(pricing.ParseCheckoutReference("order-1"))(t)
	if err := w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
		first = o.Redeem(save.code, sqlgen.Val(alice), order1)
		again = o.Redeem(save.code, sqlgen.Val(alice), order1)
	}); err != nil {
		t.Fatalf("a retry: %v", err)
	}
	if a, err := first.Get(); err != nil {
		t.Fatal(err)
	} else if b, err := again.Get(); err != nil || a != b {
		t.Fatalf("a retry found redemption %d, then %d (%v)", a, b, err)
	}
	consistent(save, 1)
	// another party cannot take the reference of a redemption
	if _, err := w.redeem(save.code, bob, "order-1"); refusal(err) != pricing.CouponUnavailable {
		t.Fatalf("a reference used by another party: %v", err)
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
			return w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
				o.CreateCoupon(sqlgen.Val(promotion), spec)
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
		_, err := w.d.Open(t, platform.RoleApp, false).Exec(`UPDATE pricing.redemptions
			SET reference = 'x'`)
		if platform.SQLState(err) != "42501" {
			t.Errorf("an update as the application: %v", err)
		}
		consistent(save, 3)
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

// A retry of a redemption that races itself redeems once: every attempt finds the one redemption.
func TestARetriedRedemptionRacingItselfRedeemsOnce(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	party := w.shop.Party(t, "Alice")
	c := w.coupon(t, "RETRIED", nil, 1, promo{})
	errs := testpg.Together(8, func(int) error {
		_, err := w.redeem(c.code, party, "checkout-1")
		return err
	})
	for _, err := range errs {
		if err != nil {
			t.Errorf("an attempt: %v", err)
		}
	}
	if n := w.count(t, `SELECT redeemed_count FROM pricing.coupons WHERE tenant_id = $1
		AND id = $2`, int64(w.tenant), c.id); n != 1 {
		t.Fatalf("redeemed %d times", n)
	}
}

// Whatever mix of redemptions arrives (new ones, retries, other parties, other coupons) and of
// references that give theirs back (once or again), each is accepted or refused as the limits say,
// and the counters of the coupons and of their parties are the redemptions in force: the numbers
// the limits rest on.
func TestRedemptionCountersAreTheRedemptions(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	r := rand.New(rand.NewPCG(21, 22))
	parties := []int64{w.shop.Party(t, "Alice"), w.shop.Party(t, "Bob"), w.shop.Party(t, "Carol")}
	three := int64(3)
	type limits struct {
		coupon   shopCoupon
		max      int64 // 0: unlimited
		perParty int
	}
	coupons := []limits{{w.coupon(t, "CNTA", &three, 2, promo{}), 3, 2},
		{w.coupon(t, "CNTB", nil, 1, promo{}), 0, 1}, {w.coupon(t, "CNTC", nil, 3, promo{}), 0, 3}}
	byParty := map[[2]int]int{} // redemptions of (coupon, party)
	total := map[int]int{}      // redemptions of a coupon
	owner := map[string]int{}   // the party that redeemed with a reference, per coupon
	returned := map[string]bool{}
	recorded := map[int]int{} // rows of a coupon, given back or not
	for step := range 200 {
		ci, pi := r.IntN(len(coupons)), r.IntN(len(parties))
		c, ref := coupons[ci], fmt.Sprint("ref-", r.IntN(30))
		if r.IntN(4) == 0 {
			parsed := get(pricing.ParseCheckoutReference(ref))(t)
			if err := w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) {
				o.Unredeem(parsed.Query())
			}); err != nil {
				t.Fatalf("step %d: giving back: %v", step, err)
			}
			for ci := range coupons {
				key := fmt.Sprint(ci, ref)
				if p, ok := owner[key]; ok && !returned[key] {
					returned[key] = true
					byParty[[2]int{ci, p}]--
					total[ci]--
				}
			}
			continue
		}
		_, err := w.redeem(c.coupon.code, parties[pi], ref)
		prior, seen := owner[fmt.Sprint(ci, ref)]
		partyFull := byParty[[2]int{ci, pi}] >= c.perParty
		couponFull := c.max > 0 && int64(total[ci]) >= c.max
		switch {
		case returned[fmt.Sprint(ci, ref)]: // what was given back is not taken again
			if refusal(err) != pricing.CouponUnavailable {
				t.Fatalf("step %d: a reference that gave back: %v", step, err)
			}
		case seen && prior == pi: // a retry finds its redemption again
			if err != nil {
				t.Fatalf("step %d: a retry: %v", step, err)
			}
		case seen: // the reference is another party's: this one has no redemption to find
			if refusal(err) != pricing.CouponUnavailable {
				t.Fatalf("step %d: another party's reference: %v", step, err)
			}
		case partyFull:
			if refusal(err) != pricing.PartyLimitReached {
				t.Fatalf("step %d: a party at its share: %v", step, err)
			}
		case couponFull:
			if refusal(err) != pricing.CouponUnavailable {
				t.Fatalf("step %d: a coupon used up: %v", step, err)
			}
		default:
			if err != nil {
				t.Fatalf("step %d: %v", step, err)
			}
			owner[fmt.Sprint(ci, ref)] = pi
			byParty[[2]int{ci, pi}]++
			total[ci]++
			recorded[ci]++
		}
	}
	if len(returned) == 0 {
		t.Fatal("nothing was given back")
	}
	for ci, c := range coupons {
		if n := w.count(t, `SELECT redeemed_count FROM pricing.coupons WHERE tenant_id = $1
			AND id = $2`, int64(w.tenant), c.coupon.id); n != int64(total[ci]) {
			t.Errorf("coupon %d counts %d, %d are in force", ci, n, total[ci])
		}
		if n := w.count(t, `SELECT count(*) FROM pricing.redemptions WHERE tenant_id = $1
			AND coupon_id = $2`, int64(w.tenant), c.coupon.id); n != int64(recorded[ci]) {
			t.Errorf("coupon %d has %d redemptions, %d were recorded", ci, n, recorded[ci])
		}
		for pi, party := range parties {
			n := w.count(t, `SELECT coalesce(sum(redeemed_count), 0) FROM pricing.coupon_parties
				WHERE tenant_id = $1 AND coupon_id = $2 AND party_id = $3`, int64(w.tenant),
				c.coupon.id, party)
			if n != int64(byParty[[2]int{ci, pi}]) {
				t.Errorf("coupon %d counts %d for party %d, %d were recorded", ci, n, pi,
					byParty[[2]int{ci, pi}])
			}
		}
	}
}

// The limits are constraints of the counters, whoever writes them: a count past a limit is refused
// as the redemption past it is, and a party's copy of the limit is the coupon's. The redemptions
// are a record the roles of the application add to and never change.
func TestRedemptionLimitsAreConstraints(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tenant := int64(w.tenant)
	const partyLimitFK = "coupon_parties_tenant_id_coupon_id_max_per_party_fkey"
	alice := w.shop.Party(t, "Alice")
	two := int64(2)
	c := w.coupon(t, "LIMITED", &two, 1, promo{})
	if _, err := w.redeem(c.code, alice, "r1"); err != nil {
		t.Fatal(err)
	}
	for name, q := range map[string]struct{ sql, constraint string }{
		"a coupon counted past its limit": {`UPDATE pricing.coupons SET redeemed_count = 3
			WHERE tenant_id = $1 AND id = $2`, "coupons_redemptions_within_limit"},
		"a party counted past its share": {`UPDATE pricing.coupon_parties SET redeemed_count = 2
			WHERE tenant_id = $1 AND coupon_id = $2`, "redemptions_within_party_limit"},
		"a party with another limit than its coupon's": {`UPDATE pricing.coupon_parties
			SET max_per_party = 5 WHERE tenant_id = $1 AND coupon_id = $2`,
			partyLimitFK},
		"a limit changed under its parties": {`UPDATE pricing.coupons SET max_per_party = 5
			WHERE tenant_id = $1 AND id = $2`, partyLimitFK},
		"a negative count": {`UPDATE pricing.coupons SET redeemed_count = -1
			WHERE tenant_id = $1 AND id = $2`, "coupons_redeemed_count_check"},
	} {
		err := w.d.AsOwner(t, w.tenant, q.sql, tenant, c.id)
		if platform.Constraint(err) != q.constraint {
			t.Errorf("%s: %v", name, err)
		}
	}
	pools := map[string]*sql.DB{platform.RoleApp: w.d.Open(t, platform.RoleApp, false),
		platform.RoleOperator: w.d.Open(t, platform.RoleOperator, false)}
	for _, q := range []string{`UPDATE pricing.redemptions SET reference = 'x'`,
		`DELETE FROM pricing.redemptions`, `TRUNCATE pricing.redemptions`} {
		for role, pool := range pools {
			if _, err := pool.Exec(q); platform.SQLState(err) != "42501" {
				t.Errorf("%s as %s: %v", q, role, err)
			}
		}
	}
}

// A promotion or a coupon is refused where it breaks a rule of the table, at the edge of each
// range and not before: what the constructors refuse the tables refuse too.
func TestTheTablesRefuseWhatTheConstructorsRefuse(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tenant := int64(w.tenant)
	c := w.coupon(t, "EDGES", nil, 1, promo{})
	long := func(n int, prefix string) string { return prefix + strings.Repeat("A", n-len(prefix)) }
	promotion := func(name, kind, bps, amount, period string) (string, []any) {
		return `INSERT INTO pricing.promotions (tenant_id, name, kind, percent_bps, amount_minor,
			needs_coupon, period) VALUES ($1, $2, $3, ` + bps + `, ` + amount + `, true, ` +
			period + `)`, []any{tenant, name, kind}
	}
	type edge struct {
		name       string
		q          string
		args       []any
		constraint string // "" when the row is fine
	}
	var edges []edge
	add := func(name, constraint string, q string, args []any) {
		edges = append(edges, edge{name, q, args, constraint})
	}
	for _, e := range []struct {
		name, constraint, promotionName, kind, bps, amount, period string
	}{
		{"a name of 100", "", long(100, ""), "percent", "100", "NULL", "'[2020-01-01,)'"},
		{"a name of 101", "promotions_name_check", long(101, ""), "percent", "100", "NULL",
			"'[2020-01-01,)'"},
		{"no name", "promotions_name_check", "", "percent", "100", "NULL", "'[2020-01-01,)'"},
		{"10000 bps", "", "p", "percent", "10000", "NULL", "'[2020-01-01,)'"},
		{"10001 bps", "promotions_percent_bps_check", "p", "percent", "10001", "NULL",
			"'[2020-01-01,)'"},
		{"1 bps", "", "p", "percent", "1", "NULL", "'[2020-01-01,)'"},
		{"0 bps", "promotions_percent_bps_check", "p", "percent", "0", "NULL", "'[2020-01-01,)'"},
		{"1 off", "", "p", "fixed", "NULL", "1", "'[2020-01-01,)'"},
		{"0 off", "promotions_amount_minor_check", "p", "fixed", "NULL", "0", "'[2020-01-01,)'"},
		{"both", "promotions_value_matches_kind", "p", "fixed", "100", "1", "'[2020-01-01,)'"},
		{"a window with its end included", "promotions_period_is_proper", "p", "percent", "100",
			"NULL", "'[2020-01-01,2021-01-01]'"},
		{"a window without its start", "promotions_period_is_proper", "p", "percent", "100",
			"NULL", "'(2020-01-01,2021-01-01)'"},
		{"an empty window", "promotions_period_is_proper", "p", "percent", "100", "NULL",
			"'empty'"},
	} {
		q, args := promotion(e.promotionName, e.kind, e.bps, e.amount, e.period)
		add(e.name, e.constraint, q, args)
	}
	coupon := `INSERT INTO pricing.coupons (tenant_id, promotion_id, code, max_redemptions,
		max_per_party) SELECT $1, promotion_id, $2, $3, $4 FROM pricing.coupons
		WHERE tenant_id = $1 AND id = $5`
	for _, e := range []struct {
		name, constraint, code string
		max                    any
		perParty               int
	}{
		{"a code of 3", "", "ABC", nil, 1},
		{"a code of 2", "coupons_code_check", "AB", nil, 1},
		{"a code of 32", "", long(32, ""), nil, 1},
		{"a code of 33", "coupons_code_check", long(33, ""), nil, 1},
		{"a lowercase code", "coupons_code_check", "abc", nil, 1},
		{"a code that starts with a dash", "coupons_code_check", "-AB", nil, 1},
		{"a code with a dash and an underscore", "", "A-B_C", nil, 1},
		{"1 redemption", "", "OKC", 1, 1},
		{"0 redemptions", "coupons_max_redemptions_check", "OKD", 0, 1},
		{"1 per party", "", "OKE", nil, 1},
		{"0 per party", "coupons_max_per_party_check", "OKF", nil, 0},
	} {
		add(e.name, e.constraint, coupon, []any{tenant, e.code, e.max, e.perParty, c.id})
	}
	for _, e := range edges {
		err := w.d.AsOwner(t, w.tenant, e.q, e.args...)
		if got := platform.Constraint(err); got != e.constraint || got == "" && err != nil {
			t.Errorf("%s: %v", e.name, err)
		}
	}
}

// What a promotion or a redemption refers to is of the same tenant: another tenant's seller or
// party is refused by the database, whatever the statement.
func TestPricingReferencesStayInTheTenant(t *testing.T) {
	t.Parallel()
	a, b := newWorld(t), newWorld(t)
	foreignSeller := b.shop.Seller
	foreignParty := b.shop.Party(t, "Stranger")
	c := a.coupon(t, "XTENANT", nil, 1, promo{})
	err := a.d.AsOwner(t, a.tenant, `INSERT INTO pricing.promotions (tenant_id, name, kind,
		percent_bps, seller_id, needs_coupon, period)
		VALUES ($1, 'x', 'percent', 100, $2, false, tstzrange(now(), NULL))`,
		int64(a.tenant), foreignSeller)
	if platform.SQLState(err) != "23503" {
		t.Errorf("a promotion of another tenant's seller: %v", err)
	}
	err = a.d.AsOwner(t, a.tenant, `INSERT INTO pricing.redemptions (tenant_id, coupon_id, party_id,
		reference) VALUES ($1, $2, $3, 'x')`, int64(a.tenant), c.id, foreignParty)
	if platform.SQLState(err) != "23503" {
		t.Errorf("a redemption by another tenant's party: %v", err)
	}
	err = a.d.AsOwner(t, a.tenant, `INSERT INTO pricing.coupon_parties (tenant_id, coupon_id,
		party_id, max_per_party, redeemed_count) VALUES ($1, $2, $3, 1, 0)`, int64(a.tenant), c.id,
		foreignParty)
	if platform.SQLState(err) != "23503" {
		t.Errorf("a count for another tenant's party: %v", err)
	}
}

// The count of the promotions that apply by themselves is a constraint of its counter, and the
// counter is the number of them: creating and ending, in any order, keeps it so.
func TestAutomaticPromotionsAreCounted(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tenant := int64(w.tenant)
	err := w.d.AsOwner(t, w.tenant, `INSERT INTO pricing.promotion_counts (tenant_id, automatic)
		VALUES ($1, $2) ON CONFLICT (tenant_id) DO UPDATE SET automatic = EXCLUDED.automatic`,
		tenant, pricing.MaxAutomaticPromotions+1)
	if refusal(err) != pricing.TooManyPromotions {
		t.Errorf("a counter past the limit: %v", err)
	}
	err = w.d.AsOwner(t, w.tenant, `INSERT INTO pricing.promotion_counts (tenant_id, automatic)
		VALUES ($1, -1)`, tenant)
	if platform.Constraint(err) != "promotion_counts_automatic_check" {
		t.Errorf("a negative counter: %v", err)
	}

	r := rand.New(rand.NewPCG(31, 32))
	now := time.Now().UTC().Truncate(time.Second)
	fixed := get(pricing.Fixed(10))(t)
	var live []int64 // the promotions that are active, automatic or not
	for step := range 80 {
		needsCoupon := r.IntN(3) == 0
		if len(live) > 0 && r.IntN(3) == 0 {
			i := r.IntN(len(live))
			end := live[i]
			live = slices.Delete(live, i, i+1)
			if err := w.endPromotion(end); err != nil {
				t.Fatal(err)
			}
			continue
		}
		win := get(pricing.NewWindow(now, nil))(t)
		spec := get(pricing.NewPromotion("p", fixed, win, nil, needsCoupon))(t)
		var f *sqlgen.RowFuture[int64]
		err := w.write(func(o pricing.Ops, _ *sqlgen.Pipeline) { f = o.CreatePromotion(spec) })
		automatic := w.count(t, `SELECT count(*) FROM pricing.promotions WHERE tenant_id = $1
			AND NOT needs_coupon AND status = 'active'`, tenant)
		switch {
		case err == nil:
			live = append(live, get(f.Get())(t))
		case refusal(err) != pricing.TooManyPromotions ||
			automatic != pricing.MaxAutomaticPromotions:
			t.Fatalf("step %d: %v with %d automatic promotions", step, err, automatic)
		}
		counted := w.count(t, `SELECT coalesce(max(automatic), 0) FROM pricing.promotion_counts
			WHERE tenant_id = $1`, tenant)
		if counted != automatic {
			t.Fatalf("step %d: the counter says %d, there are %d", step, counted, automatic)
		}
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
	if err := a.setPrice(listing, 500); err != nil {
		t.Fatal(err)
	}

	if _, err := b.redeem(c.code, party, "x"); refusal(err) != pricing.CouponUnavailable {
		t.Errorf("another tenant redeems a code: %v", err)
	}
	var f *sqlgen.SliceFuture[pricing.Promotion]
	var h *sqlgen.SliceFuture[pricing.PricePeriod]
	var g *sqlgen.RowFuture[pricing.Coupon]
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
	// scoped to b, writing a's rows: b sees no listing of a's to change
	err := b.app.Write(context.Background(), b.tenant, func(p *sqlgen.Pipeline) error {
		a.changePrice(p, listing, 1)
		return nil
	})
	if platform.AssertionLabel(err) != "change price" {
		t.Errorf("writing another tenant's prices: %v", err)
	}
	if n := a.count(t, `SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1`,
		int64(a.tenant)); n != 2 {
		t.Errorf("%d periods after the refused write, want 2", n)
	}
}
