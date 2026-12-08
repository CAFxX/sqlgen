package app_test

import (
	"cmp"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// ---- A shop to buy in ----

type shop struct {
	*testpg.Shop
	d     *testpg.DB
	a     *app.App
	db    *platform.DB
	turns *testpg.Turns
	super *sql.DB // for what no platform role may read: DBOS's tables
}

// newShop is a marketplace of the test's own in the shared database, used through the wire path.
func newShop(t *testing.T) *shop { return shopIn(t, testpg.Get(t), nil) }

// shopIn is a marketplace in d; with db nil, used through the wire path, counting round trips.
func shopIn(t *testing.T, d *testpg.DB, db *platform.DB) *shop {
	t.Helper()
	s := &shop{Shop: d.NewShop(t), d: d, db: db}
	if db == nil {
		s.db, s.turns = d.PlatformCounting(t, platform.RoleApp)
	}
	s.a = app.New(s.db)
	s.super = d.OpenSuperuser(t)
	return s
}

func get[T any](v T, err error) func(testing.TB) T {
	return func(tb testing.TB) T {
		tb.Helper()
		if err != nil {
			tb.Fatal(err)
		}
		return v
	}
}

func (s *shop) write(t testing.TB, queue func(p *sqlgen.Pipeline) error) {
	t.Helper()
	if err := s.db.Write(ctx, s.Tenant, queue); err != nil {
		t.Fatal(err)
	}
}

// item is a listing on sale: which variant, of which seller.
type item struct{ listing, variant, seller int64 }

// items adds a product of the shop's seller offered at each price (a variant each), with stock of
// each.
func (s *shop) items(t testing.TB, title string, stock int64, prices ...int64) []item {
	t.Helper()
	var out []item
	for _, o := range s.Offers(t, s.Product(t, title, prices...)) {
		out = append(out, item{o.Listing, o.Variant, s.Seller})
	}
	for _, it := range out {
		s.receive(t, it, stock)
	}
	return out
}

var references atomic.Int64

func (s *shop) receive(t testing.TB, it item, units int64) {
	t.Helper()
	if units == 0 {
		return
	}
	lines := get(inventory.NewLines(inventory.Line{Variant: it.variant, Seller: it.seller,
		Quantity: units}))(t)
	s.write(t, func(p *sqlgen.Pipeline) error {
		_, err := inventory.In(p, s.Tenant).Receive(lines, fmt.Sprint("r", references.Add(1)))
		return err
	})
}

// seller adds an active seller.
func (s *shop) seller(t testing.TB, slug string) int64 {
	t.Helper()
	party := s.ID(t, `INSERT INTO tenants.parties (tenant_id, kind, display_name)
		VALUES ($1, 'organization', $2) RETURNING id`, s.Tenant, slug)
	id := s.ID(t, `INSERT INTO sellers.sellers (tenant_id, party_id, slug, status)
		VALUES ($1, $2, $3, 'active') RETURNING id`, s.Tenant, party, slug)
	s.Exec(t, `INSERT INTO sellers.fulfillment_locations (tenant_id, seller_id, country, city,
			postal_code, address_line)
		VALUES ($1, $2, 'NL', 'Leiden', '2311', '1 Breestraat')`, s.Tenant, id)
	return id
}

// offer makes the seller offer the item's variant at the price, with stock.
func (s *shop) offer(t testing.TB, seller int64, of item, price, stock int64) item {
	t.Helper()
	it := s.listed(t, seller, of, "new", price)
	s.receive(t, it, stock)
	return it
}

// listed makes the seller's published listing of the item's variant, in the condition.
func (s *shop) listed(t testing.TB, seller int64, of item, condition string, price int64) item {
	t.Helper()
	listing := s.ID(t, `WITH l AS (
			INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku, condition,
				price_minor, state, published_at)
			VALUES ($1, $2, $3, $6::text || $3::bigint, $6, $4, 'published', now())
			RETURNING id, price_minor
		), h AS (
			INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
			SELECT $1, l.id, tstzrange($5, NULL, '[)'), l.price_minor FROM l
		)
		SELECT id FROM l`, s.Tenant, seller, of.variant, price, testpg.PricedSince, condition)
	return item{listing, of.variant, seller}
}

// promotion starts a promotion an hour ago (of one seller, or all with seller nil); a promotion
// that needs a coupon gets one, of code, which may be redeemed max times (nil: no limit), perParty
// times by a party.
func (s *shop) promotion(t testing.TB, d pricing.Discount, seller *int64, code string,
	max *int64, perParty int32) {
	t.Helper()
	win := get(pricing.NewWindow(time.Now().Add(-time.Hour), nil))(t)
	spec := get(pricing.NewPromotion("promotion "+code, d, win, seller, code != ""))(t)
	s.write(t, func(p *sqlgen.Pipeline) error {
		id := pricing.In(p, s.Tenant).CreatePromotion(spec)
		if code != "" {
			coupon := get(pricing.NewCoupon(get(pricing.ParseCouponCode(code))(t), max,
				perParty))(t)
			pricing.In(p, s.Tenant).CreateCoupon(id.Arg(), coupon)
		}
		return nil
	})
}

func (s *shop) put(t testing.TB, buyer int64, it item, quantity int) int64 {
	t.Helper()
	return get(s.a.PutInCart(ctx, s.Tenant, buyer, it.listing, quantity))(t)
}

// line of a cart: an item and its quantity.
type cartLine struct {
	it       item
	quantity int
}

// fill puts the lines in the buyer's cart in one pipeline and returns the cart's revision.
func (s *shop) fill(t testing.TB, buyer int64, lines ...cartLine) int64 {
	t.Helper()
	var rev *sqlgen.RowFuture[int64]
	s.write(t, func(p *sqlgen.Pipeline) (err error) {
		for _, l := range lines {
			rev, err = orders.In(p, s.Tenant).PutInCart(buyer, l.it.listing, l.quantity)
			if err != nil {
				return err
			}
		}
		return nil
	})
	return get(rev.Get())(t)
}

// couponCode is the code, nil for "".
func couponCode(t testing.TB, code string) *pricing.CouponCode {
	t.Helper()
	if code == "" {
		return nil
	}
	return ptr(get(pricing.ParseCouponCode(code))(t))
}

// eur is an amount in the test shops' currency.
func eur(t testing.TB, minor int64) orders.Money {
	t.Helper()
	return get(orders.NewMoney(minor, "EUR"))(t)
}

func request(t testing.TB, key string, revision int64, code string,
	due orders.Money) orders.Request {
	t.Helper()
	return get(orders.NewRequest(get(orders.ParseIdempotencyKey(key))(t), revision,
		couponCode(t, code), due))(t)
}

// ask is the request of a buyer who checks out what the cart page shows them with the coupon: its
// revision, and its total.
func (s *shop) ask(t testing.TB, buyer int64, key, code string) orders.Request {
	t.Helper()
	page := get(s.a.Cart(ctx, s.Tenant, buyer, couponCode(t, code)))(t)
	return request(t, key, page.Cart.Revision, code, eur(t, page.Total.TotalMinor))
}

// refused is the refusal of whichever module err is, nil for none.
func refused(err error) any {
	if r, ok := orders.AsRefusal(err); ok {
		return r
	}
	if r, ok := pricing.AsRefusal(err); ok {
		return r
	}
	if r, ok := inventory.AsRefusal(err); ok {
		return r
	}
	return nil
}

// footprint is what a checkout of the buyer under the key leaves in every module.
type footprint struct{ orders, events, holds, redemptions, workflows int64 }

func (s *shop) footprint(t testing.TB, buyer int64, key string) (f footprint) {
	t.Helper()
	name := fmt.Sprintf("checkout:%d:%s", buyer, key)
	// The workflows counted are the tenant's but those of another buyer's payment: one that names
	// no payment at all is counted too.
	err := s.super.QueryRow(`SELECT
		(SELECT count(*) FROM orders.orders WHERE tenant_id = $1 AND buyer_party_id = $2),
		(SELECT count(*) FROM orders.order_events e JOIN orders.orders o
			ON o.tenant_id = e.tenant_id AND o.id = e.order_id
			WHERE o.tenant_id = $1 AND o.buyer_party_id = $2),
		(SELECT count(*) FROM inventory.reservations WHERE tenant_id = $1 AND holder = $3),
		(SELECT count(*) FROM pricing.redemptions WHERE tenant_id = $1 AND reference = $3),
		(SELECT count(*) FROM dbos.workflow_status w
			WHERE starts_with(w.workflow_uuid, 'pay:' || $1 || ':') AND NOT EXISTS (
				SELECT FROM payments.intents i JOIN orders.orders o
					ON o.tenant_id = i.tenant_id AND o.id = i.order_id
				WHERE i.tenant_id = $1 AND o.buyer_party_id <> $2
					AND w.workflow_uuid = 'pay:' || $1 || ':' || i.public_id))`,
		s.Tenant, buyer, name).Scan(&f.orders, &f.events, &f.holds, &f.redemptions,
		&f.workflows)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// ---- The oracle ----

// line is what a line of an order costs, as the oracle computes it.
type line struct {
	listing, seller, quantity, price, discount int64
	coupon                                     int64
}

func (l line) net() int64 { return l.quantity * (l.price - l.discount) }

// couponShares is what a coupon takes off each line it applies to (those of its seller, or all with
// seller 0), independently of the statement that does it: a percent of each line's price after
// the automatic promotion, rounded down; a fixed amount (up to what those lines cost) split in
// proportion, rounded down, and the units left over one each to the largest remainders (the lowest
// listing on a tie).
func couponShares(lines []line, percentBPS, amount, seller int64) {
	var eligible []int
	var base int64
	for i, l := range lines {
		if seller == 0 || l.seller == seller {
			eligible = append(eligible, i)
			base += l.net()
		}
	}
	if percentBPS > 0 {
		for _, i := range eligible {
			lines[i].coupon = lines[i].net() * percentBPS / 10000
		}
		return
	}
	if base == 0 {
		return
	}
	total := min(amount, base)
	left := total
	remainder := map[int]int64{}
	for _, i := range eligible {
		lines[i].coupon = total * lines[i].net() / base
		remainder[i] = total * lines[i].net() % base
		left -= lines[i].coupon
	}
	slices.SortStableFunc(eligible, func(a, b int) int {
		return cmp.Or(cmp.Compare(remainder[b], remainder[a]),
			cmp.Compare(lines[a].listing, lines[b].listing))
	})
	for _, i := range eligible[:left] {
		lines[i].coupon++
	}
}

// ---- Tests ----

// A checkout places the cart as one order, split by seller, each line a snapshot of what it cost,
// with the automatic promotion and the coupon taken off: the example worked by hand. It holds the
// stock for the payment window, redeems the coupon once and closes the cart, in one round trip, as
// do the cart's changes and the pages; a retry answers the same order and changes nothing.
func TestCheckoutPlacesTheCartInOneRoundTrip(t *testing.T) {
	t.Parallel()
	s := newShop(t)
	other := s.seller(t, "other")
	mug := s.items(t, "Mug", 10, 1999)[0]
	tees := s.items(t, "Tee", 10, 1500, 2500)
	otherMug := s.offer(t, other, mug, 1800, 5)
	s.promotion(t, get(pricing.Percent(1000))(t), &s.Seller, "", nil, 0)
	s.promotion(t, get(pricing.Fixed(500))(t), nil, "SAVE5", nil, 1)
	buyer, warm := s.Party(t, "buyer"), s.Party(t, "warm")

	var rev int64
	if n := turnsOf(t, s.turns, func(attempt int) {
		rev = s.put(t, []int64{warm, buyer}[attempt], mug, 2)
	}); n != 1 {
		t.Errorf("putting in the cart took %d round trips", n)
	}
	for _, put := range []struct {
		it item
		q  int
	}{{tees[0], 1}, {tees[1], 3}, {otherMug, 1}} {
		if next := s.put(t, buyer, put.it, put.q); next <= rev {
			t.Fatalf("revision %d after %d", next, rev)
		}
		rev = s.put(t, buyer, put.it, put.q)
	}

	var page app.CartPage
	if n := turnsOf(t, s.turns, func(int) {
		page = get(s.a.Cart(ctx, s.Tenant, buyer, couponCode(t, "SAVE5")))(t)
	}); n != 1 {
		t.Errorf("the cart page took %d round trips", n)
	}
	if page.Cart.Revision != rev || page.Cart.LineCount != 4 || len(page.Lines) != 4 {
		t.Fatalf("cart %+v, %d lines, want revision %d and 4 lines", page.Cart, len(page.Lines),
			rev)
	}
	if want := (orders.CartTotal{Orderable: true, SubtotalMinor: 14798, DiscountMinor: 1798,
		CouponMinor: 500, TotalMinor: 13000, Currency: "EUR"}); page.Total != want {
		t.Fatalf("the cart page's total %+v, want %+v", page.Total, want)
	}
	for _, l := range page.Lines {
		if !l.Orderable || !l.InStock || l.PriceMinor == nil || l.Title == nil {
			t.Errorf("cart line %+v", l)
		}
	}

	// the warm-up places the order of another buyer, so that the measured one has every shape
	_ = s.put(t, warm, tees[0], 1)
	requests := [2]orders.Request{s.ask(t, warm, "warm-1", "SAVE5"),
		request(t, "order-1", rev, "SAVE5", eur(t, page.Total.TotalMinor))}
	var placed app.Placed
	if n := turnsOf(t, s.turns, func(attempt int) {
		placed = get(s.a.Checkout(ctx, s.Tenant, []int64{warm, buyer}[attempt],
			requests[attempt]))(t)
	}); n != 1 {
		t.Errorf("the checkout took %d round trips", n)
	}
	if placed.Replayed {
		t.Fatal("a first checkout replayed")
	}
	o := placed.Order
	if o.SubtotalMinor != 14798 || o.DiscountMinor != 1798 || o.TotalMinor != 13000 ||
		o.LineCount != 4 || o.Status != "placed" || o.CouponPromotionID == nil {
		t.Fatalf("order %+v", o)
	}

	var order app.OrderPage
	if n := turnsOf(t, s.turns, func(int) {
		order = get(s.a.Order(ctx, s.Tenant, buyer, o.PublicID))(t)
	}); n != 1 {
		t.Errorf("the order page took %d round trips", n)
	}
	type sub struct{ seller, lines, subtotal, discount, total int64 }
	var subs []sub
	for _, so := range order.Suborders {
		subs = append(subs, sub{so.SellerID, int64(so.LineCount), so.SubtotalMinor,
			so.DiscountMinor, so.TotalMinor})
	}
	want := []sub{{s.Seller, 3, 12998, 1731, 11267}, {other, 1, 1800, 67, 1733}}
	if !slices.Equal(subs, want) {
		t.Fatalf("suborders %+v, want %+v", subs, want)
	}
	if len(order.Events) != 1 || order.Events[0] != (orders.OrderEvent{Sequence: 1, Kind: "placed",
		OccurredAt: o.PlacedAt}) {
		t.Fatalf("the order's history %+v", order.Events)
	}
	coupons := map[int64]int64{mug.listing: 133, tees[0].listing: 50, tees[1].listing: 250,
		otherMug.listing: 67}
	for _, l := range order.Lines {
		net := int64(l.Quantity) * (l.UnitPriceMinor - l.UnitDiscountMinor)
		if l.CouponDiscountMinor != coupons[l.ListingID] ||
			l.TotalMinor != net-l.CouponDiscountMinor {
			t.Errorf("line %+v", l)
		}
	}

	if f := s.footprint(t, buyer, "order-1"); f != (footprint{1, 1, 4, 1, 1}) {
		t.Fatalf("the checkout left %+v", f)
	}
	// an order is its buyer's: another buyer of the marketplace does not find it
	if _, err := s.a.Order(ctx, s.Tenant, warm, o.PublicID); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("another buyer read the order: %v", err)
	}
	holds := get(func() ([]inventory.Reservation, error) {
		var f *sqlgen.SliceFuture[inventory.Reservation]
		err := s.db.Read(ctx, s.Tenant, func(p *sqlgen.Pipeline) error {
			f = inventory.In(p, s.Tenant).ReservationsOf(get(inventory.NewHolder(
				fmt.Sprintf("checkout:%d:order-1", buyer)))(t))
			return nil
		})
		if err != nil {
			return nil, err
		}
		return f.Get()
	}())(t)
	for _, h := range holds {
		if h.Status != "active" || h.ExpiresAt.Sub(h.CreatedAt) != orders.PaymentWindow {
			t.Errorf("hold %+v", h)
		}
	}
	if _, err := s.a.Cart(ctx, s.Tenant, buyer, nil); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("the cart after its checkout: %v", err)
	}

	// a retry answers the same order in one round trip, and changes nothing
	if n := turnsOf(t, s.turns, func(int) {
		again := get(s.a.Checkout(ctx, s.Tenant, buyer, requests[1]))(t)
		if !again.Replayed || again.Order.ID != o.ID || again.Order.TotalMinor != o.TotalMinor {
			t.Fatalf("a retry answered %+v", again)
		}
	}); n != 1 {
		t.Errorf("a retry took %d round trips", n)
	}
	if f := s.footprint(t, buyer, "order-1"); f != (footprint{1, 1, 4, 1, 1}) {
		t.Fatalf("the retries left %+v", f)
	}

	// what the order says it cost is what it cost then: renaming the product changes no line
	s.Exec(t, `UPDATE catalog.products SET title = 'Renamed' WHERE tenant_id = $1`, s.Tenant)
	for _, l := range get(s.a.Order(ctx, s.Tenant, buyer, o.PublicID))(t).Lines {
		var size string
		if err := s.DB().QueryRow(`SELECT size FROM catalog.variants WHERE id = $1`,
			l.VariantID).Scan(&size); err != nil {
			t.Fatal(err)
		}
		if title := map[bool]string{true: "Mug", false: "Tee"}[l.VariantID == mug.variant] +
			" (" + size + ")"; l.Title != title {
			t.Errorf("line title %q, want %q", l.Title, title)
		}
	}
}

// Whatever the cart and the coupon, every line costs what the oracle says (the automatic
// promotion's discount is the seller's, the coupon's share is its rule), and the totals of the
// order and of each suborder are the sums of their lines.
func TestCheckoutChargesWhatTheOracleSays(t *testing.T) {
	t.Parallel()
	s := newShop(t)
	other := s.seller(t, "other")
	const autoBPS = 1500 // the shop's seller's automatic promotion
	s.promotion(t, get(pricing.Percent(autoBPS))(t), &s.Seller, "", nil, 0)
	rng := rand.New(rand.NewPCG(7, 11))
	var pool []item
	price := map[int64]int64{}
	for i := range 6 {
		p := rng.Int64N(5000)
		if i == 0 {
			p = 0 // a free line: its share of a fixed coupon is nothing
		}
		it := s.items(t, fmt.Sprint("Thing ", i), 1000, p)[0]
		p2 := rng.Int64N(5000) + 1
		it2 := s.offer(t, other, it, p2, 1000)
		price[it.listing], price[it2.listing] = p, p2
		pool = append(pool, it, it2)
	}
	type coupon struct {
		code                string
		bps, amount, seller int64
	}
	var coupons []coupon
	for i := range 8 {
		c := coupon{code: fmt.Sprintf("C%03d", i)}
		var d pricing.Discount
		if i%2 == 0 {
			c.bps = rng.Int64N(10000) + 1
			d = get(pricing.Percent(int32(c.bps)))(t)
		} else {
			c.amount = rng.Int64N(20000) + 1
			d = get(pricing.Fixed(c.amount))(t)
		}
		var of *int64
		switch i % 3 {
		case 1:
			c.seller, of = s.Seller, &s.Seller
		case 2:
			c.seller, of = other, &other
		}
		s.promotion(t, d, of, c.code, nil, 1)
		coupons = append(coupons, c)
	}
	var placed atomic.Int64
	t.Run("carts", func(t *testing.T) {
		for i := range 24 {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				rng := rand.New(rand.NewPCG(uint64(i), 3))
				c := coupons[i%len(coupons)]
				buyer := s.Party(t, fmt.Sprint("buyer ", i))
				var lines []line
				var puts []cartLine
				for _, k := range rng.Perm(len(pool))[:1+rng.IntN(len(pool))] {
					it := pool[k]
					l := line{listing: it.listing, seller: it.seller, quantity: 1 + rng.Int64N(5),
						price: price[it.listing]}
					if it.seller == s.Seller {
						l.discount = l.price * autoBPS / 10000
					}
					puts = append(puts, cartLine{it, int(l.quantity)})
					lines = append(lines, l)
				}
				s.fill(t, buyer, puts...)
				couponShares(lines, c.bps, c.amount, c.seller)
				var due, off int64
				for _, l := range lines {
					due, off = due+l.net()-l.coupon, off+l.coupon
				}
				// the cart page shows what the oracle says, and a checkout of it charges that
				shown := get(s.a.Cart(ctx, s.Tenant, buyer, couponCode(t, c.code)))(t)
				if tt := shown.Total; !tt.Orderable || tt.TotalMinor != due ||
					tt.CouponMinor != off {
					t.Errorf("the cart page's total %+v, want %d with %d off", tt, due, off)
				}
				order, err := s.a.Checkout(ctx, s.Tenant, buyer, request(t, "k",
					shown.Cart.Revision, c.code, eur(t, due)))
				if refused(err) == orders.CouponIdle {
					if off != 0 {
						t.Fatalf("CouponIdle, but the coupon takes %d off %+v", off, lines)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				placed.Add(1)
				page := get(s.a.Order(ctx, s.Tenant, buyer, order.Order.PublicID))(t)
				slices.SortFunc(lines, func(a, b line) int {
					return cmp.Compare(a.listing, b.listing)
				})
				if len(page.Lines) != len(lines) {
					t.Fatalf("%d lines, want %d", len(page.Lines), len(lines))
				}
				var subtotal, discount int64
				bySeller := map[int64][3]int64{}
				for j, got := range page.Lines {
					want := lines[j]
					if got.ListingID != want.listing ||
						int64(got.Quantity) != want.quantity ||
						got.UnitPriceMinor != want.price ||
						got.UnitDiscountMinor != want.discount ||
						got.CouponDiscountMinor != want.coupon ||
						got.TotalMinor != want.net()-want.coupon {
						t.Errorf("line %+v, want %+v", got, want)
					}
					d := want.quantity*want.discount + want.coupon
					subtotal += want.quantity * want.price
					discount += d
					sums := bySeller[want.seller]
					bySeller[want.seller] = [3]int64{sums[0] + 1,
						sums[1] + want.quantity*want.price, sums[2] + d}
				}
				if o := order.Order; o.SubtotalMinor != subtotal || o.DiscountMinor != discount ||
					o.TotalMinor != subtotal-discount {
					t.Errorf("order %+v, want %d less %d", o, subtotal, discount)
				}
				for _, so := range page.Suborders {
					want := bySeller[so.SellerID]
					if int64(so.LineCount) != want[0] || so.SubtotalMinor != want[1] ||
						so.DiscountMinor != want[2] || so.TotalMinor != want[1]-want[2] {
						t.Errorf("suborder %+v, want %v", so, want)
					}
					delete(bySeller, so.SellerID)
				}
				if len(bySeller) > 0 {
					t.Errorf("no suborder of %v", bySeller)
				}
			})
		}
	})
	if n := placed.Load(); n < 16 {
		t.Fatalf("%d of 24 carts were placed: the rest proved nothing", n)
	}
}

// A checkout charges what the buyer was shown: the total of the cart page, with the coupon, is the
// request's amount, and a price changed since is refused (PriceChanged) with what the cart costs
// now, which a new request can agree to.
func TestACheckoutChargesWhatTheBuyerWasShown(t *testing.T) {
	t.Parallel()
	s := newShop(t)
	mug := s.items(t, "Mug", 10, 1000)[0]
	s.promotion(t, get(pricing.Percent(1000))(t), nil, "TENTH", nil, 1)
	buyer := s.Party(t, "buyer")
	s.put(t, buyer, mug, 2)
	seen := get(s.a.Cart(ctx, s.Tenant, buyer, couponCode(t, "TENTH")))(t)
	if want := (orders.CartTotal{Orderable: true, SubtotalMinor: 2000, DiscountMinor: 200,
		CouponMinor: 200, TotalMinor: 1800, Currency: "EUR"}); seen.Total != want {
		t.Fatalf("the cart page's total %+v, want %+v", seen.Total, want)
	}
	if err := s.a.ChangePrice(ctx, s.Tenant, mug.listing, 1500, nil); err != nil {
		t.Fatal(err)
	}
	first := request(t, "k", seen.Cart.Revision, "TENTH", eur(t, 1800))
	_, err := s.a.Checkout(ctx, s.Tenant, buyer, first)
	var changed *orders.PriceChangedError
	if !errors.As(err, &changed) || changed.Due != eur(t, 2700) || refused(err) !=
		orders.PriceChanged {
		t.Fatalf("a checkout of a cart repriced since the buyer saw it: %v", err)
	}
	if f := s.footprint(t, buyer, "k"); f != (footprint{}) {
		t.Fatalf("the refusal left %+v", f)
	}
	// agreeing to the new amount places the order at it; the request that did not is another
	again := request(t, "k", seen.Cart.Revision, "TENTH", changed.Due)
	if o := get(s.a.Checkout(ctx, s.Tenant, buyer, again))(t).Order; o.TotalMinor != 2700 {
		t.Fatalf("placed %+v", o)
	}
	if _, err := s.a.Checkout(ctx, s.Tenant, buyer, first); !errors.Is(err, orders.ErrKeyReused) {
		t.Fatalf("the first request after the second placed the order: %v", err)
	}
	// the page prices a coupon only as the buyer could redeem it: not one unknown, not one whose
	// share the buyer used, not one used up
	s.promotion(t, get(pricing.Percent(1000))(t), nil, "ONLY1", ptr[int64](1), 5)
	other := s.Party(t, "other")
	s.put(t, other, mug, 1)
	get(s.a.Checkout(ctx, s.Tenant, other, s.ask(t, other, "k", "ONLY1")))(t)
	s.put(t, buyer, mug, 2)
	for _, code := range []string{"NOPE", "TENTH", "ONLY1"} {
		tt := get(s.a.Cart(ctx, s.Tenant, buyer, couponCode(t, code)))(t).Total
		if tt.CouponMinor != 0 || tt.TotalMinor != 3000 {
			t.Errorf("the cart page with %s: %+v", code, tt)
		}
	}
}

// Every refusal of a checkout, or of a change of the cart, is typed, takes the round trips it
// takes, and leaves nothing behind in any module: no order, no event, no hold, no redemption, and
// the cart as it was. A refusal in the checkout's block is one round trip (the block is rolled
// back to its savepoint and the transaction goes on to commit); one that fails the whole
// transaction (a constraint, or an assertion outside a block: the cart's) is two, as the failed
// transaction needs its own ROLLBACK. Taking a line out of the cart is one.
func TestEveryRefusalIsTypedAndLeavesNothing(t *testing.T) {
	t.Parallel()
	s := newShop(t)
	other := s.seller(t, "other")
	mug := s.items(t, "Mug", 100, 1000)[0]
	scarce := s.items(t, "Scarce", 0, 1000)[0]
	paused := s.items(t, "Paused", 100, 1000, 1001, 1002) // three listings, paused case by case
	retired := s.items(t, "Retired", 100, 1000)[0]
	dear := s.items(t, "Dear", 100, orders.MaxUnitPriceMinor+1)[0]
	free := s.items(t, "Free", 100, 0)[0]
	s.Exec(t, `UPDATE sellers.listings SET state = 'paused' WHERE id = $1`, paused[2].listing)
	s.promotion(t, get(pricing.Percent(500))(t), &other, "OTHERS", nil, 1)
	s.promotion(t, get(pricing.Percent(500))(t), nil, "ONCE", nil, 1)
	s.promotion(t, get(pricing.Fixed(500))(t), nil, "FREEBIE", nil, 1)
	s.promotion(t, get(pricing.Percent(500))(t), nil, "USEDUP", ptr[int64](1), 1)
	first := s.Party(t, "first")
	s.put(t, first, mug, 1)
	get(s.a.Checkout(ctx, s.Tenant, first, s.ask(t, first, "k", "USEDUP")))(t)

	pause := func(t *testing.T, it item) {
		s.Exec(t, `UPDATE sellers.listings SET state = 'paused' WHERE id = $1`, it.listing)
	}
	// each case prepares the carts of two buyers and returns what each does: the first's warms the
	// statement cache of the counted pool, the second's is measured
	type act func(a *app.App, buyer int64) error
	checkout := func(rs [2]orders.Request) func(i int) act {
		return func(i int) act {
			return func(a *app.App, buyer int64) error {
				_, err := a.Checkout(ctx, s.Tenant, buyer, rs[i])
				return err
			}
		}
	}
	each := func(b [2]int64, ask func(buyer int64) orders.Request) [2]orders.Request {
		return [2]orders.Request{ask(b[0]), ask(b[1])}
	}
	put := func(it item, q int) func(int) act {
		return func(int) act {
			return func(a *app.App, buyer int64) error {
				_, err := a.PutInCart(ctx, s.Tenant, buyer, it.listing, q)
				return err
			}
		}
	}
	for name, c := range map[string]struct {
		prepare func(t *testing.T, b [2]int64) func(i int) act
		key     string
		want    any // nil: not a refusal
		turns   int64
	}{
		"a stale revision": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				r := s.ask(t, buyer, "refused", "")
				s.put(t, buyer, mug, 2)
				return r
			}))
		}, want: orders.CartChanged, turns: 1},
		"no cart": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(int64) orders.Request {
				return request(t, "refused", 1, "", eur(t, 1000))
			}))
		}, want: orders.CartChanged, turns: 1},
		"an empty cart": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				get(s.a.RemoveFromCart(ctx, s.Tenant, buyer, mug.listing))(t)
				return s.ask(t, buyer, "refused", "")
			}))
		}, want: orders.EmptyCart, turns: 1},
		"a listing taken off sale": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			rs := each(b, func(buyer int64) orders.Request {
				s.fill(t, buyer, cartLine{mug, 1}, cartLine{paused[0], 1})
				return s.ask(t, buyer, "refused", "")
			})
			pause(t, paused[0])
			return checkout(rs)
		}, want: orders.Unorderable, turns: 1},
		"a listing off sale alone": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			rs := each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, paused[1], 1)
				return s.ask(t, buyer, "refused", "")
			})
			pause(t, paused[1])
			return checkout(rs)
		}, want: orders.Unorderable, turns: 1},
		"a retired product": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			rs := each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, retired, 1)
				return s.ask(t, buyer, "refused", "")
			})
			s.Exec(t, `UPDATE catalog.products SET status = 'retired' WHERE id =
				(SELECT product_id FROM catalog.variants WHERE id = $1)`, retired.variant)
			return checkout(rs)
		}, want: orders.Unorderable, turns: 1},
		"a price over the bound": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, dear, 1)
				return s.ask(t, buyer, "refused", "")
			}))
		}, want: orders.Unorderable, turns: 1},
		"another amount": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				return request(t, "refused", s.put(t, buyer, mug, 1), "", eur(t, 999))
			}))
		}, want: orders.PriceChanged, turns: 1},
		"another currency": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				return request(t, "refused", s.put(t, buyer, mug, 1), "",
					get(orders.NewMoney(1000, "USD"))(t))
			}))
		}, want: orders.PriceChanged, turns: 1},
		"no stock": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, scarce, 1)
				return s.ask(t, buyer, "refused", "")
			}))
		}, want: inventory.OutOfStock, turns: 1},
		"more than the stock": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 101)
				return s.ask(t, buyer, "refused", "")
			}))
		}, want: inventory.OutOfStock, turns: 1},
		"no such coupon": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				return s.ask(t, buyer, "refused", "NOPE")
			}))
		}, want: pricing.CouponUnavailable, turns: 1},
		"a coupon used up": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				return s.ask(t, buyer, "refused", "USEDUP")
			}))
		}, want: pricing.CouponUnavailable, turns: 2},
		"a coupon of another seller": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				return s.ask(t, buyer, "refused", "OTHERS")
			}))
		}, want: orders.CouponIdle, turns: 1},
		"a coupon of free lines": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, free, 1)
				return s.ask(t, buyer, "refused", "FREEBIE")
			}))
		}, want: orders.CouponIdle, turns: 1},
		"a coupon redeemed already": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				get(s.a.Checkout(ctx, s.Tenant, buyer, s.ask(t, buyer, "first", "ONCE")))(t)
				s.put(t, buyer, mug, 1)
				return s.ask(t, buyer, "refused", "ONCE")
			}))
		}, want: pricing.PartyLimitReached, turns: 2},
		"a key used for another request": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			return checkout(each(b, func(buyer int64) orders.Request {
				s.put(t, buyer, mug, 1)
				get(s.a.Checkout(ctx, s.Tenant, buyer, s.ask(t, buyer, "same", "")))(t)
				s.put(t, buyer, mug, 1)
				return s.ask(t, buyer, "same", "")
			}))
		}, key: "same", want: orders.KeyReused, turns: 1},
		"a listing not on sale": {prepare: func(*testing.T, [2]int64) func(int) act {
			return put(paused[2], 1)
		}, want: orders.NotOnSale, turns: 2},
		"a line past the cart's bound": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			for _, buyer := range b {
				s.put(t, buyer, mug, 1)
				s.Exec(t, `UPDATE orders.carts SET line_count = $3
					WHERE tenant_id = $1 AND buyer_party_id = $2`, s.Tenant, buyer,
					orders.MaxCartLines)
			}
			return put(scarce, 1)
		}, want: orders.CartFull, turns: 2},
		"taking a line out of the cart": {prepare: func(t *testing.T, b [2]int64) func(int) act {
			for _, buyer := range b {
				s.put(t, buyer, mug, 1)
			}
			return func(int) act {
				return func(a *app.App, buyer int64) error {
					_, err := a.RemoveFromCart(ctx, s.Tenant, buyer, mug.listing)
					return err
				}
			}
		}, turns: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := [2]int64{s.Party(t, name+" (warm)"), s.Party(t, name)}
			do := c.prepare(t, b)
			db, turns := s.d.PlatformCounting(t, platform.RoleApp) // the case's own count
			a := app.New(db)
			if err := do(0)(a, b[0]); refused(err) != c.want || (c.want == nil) != (err == nil) {
				t.Fatalf("the first: %v, want %v", err, c.want)
			}
			key := cmp.Or(c.key, "refused")
			before := s.footprint(t, b[1], key)
			cartBefore, cartErr := s.a.Cart(ctx, s.Tenant, b[1], nil)
			n := turns.Count()
			err := do(1)(a, b[1])
			if n = turns.Count() - n; n != c.turns {
				t.Errorf("%d round trips, want %d", n, c.turns)
			}
			if got := refused(err); got != c.want || (c.want == nil) != (err == nil) {
				t.Fatalf("refused %v (%v), want %v", got, err, c.want)
			}
			if c.want == orders.KeyReused && !errors.Is(err, orders.ErrKeyReused) {
				t.Fatalf("%v is not ErrKeyReused", err)
			}
			if c.want == nil {
				return
			}
			if after := s.footprint(t, b[1], key); after != before {
				t.Fatalf("the refusal left %+v, before %+v", after, before)
			}
			cartAfter, err := s.a.Cart(ctx, s.Tenant, b[1], nil)
			if (err == nil) != (cartErr == nil) || cartAfter.Cart != cartBefore.Cart {
				t.Fatalf("the cart went from %+v (%v) to %+v (%v)", cartBefore.Cart, cartErr,
					cartAfter.Cart, err)
			}
		})
	}
}

// The cart refuses what it cannot hold, typed, and a quantity it cannot hold before anything is
// sent.
func TestTheCartRefusesWhatItCannotHold(t *testing.T) {
	t.Parallel()
	s := newShop(t)
	mug := s.items(t, "Mug", 0, 1000)[0]
	more := s.items(t, "More", 0, 1000)[0]
	paused := s.items(t, "Paused", 0, 1000)[0]
	s.Exec(t, `UPDATE sellers.listings SET state = 'paused' WHERE id = $1`, paused.listing)
	buyer := s.Party(t, "buyer")
	if _, err := s.a.PutInCart(ctx, s.Tenant, buyer, paused.listing, 1); refused(err) !=
		orders.NotOnSale {
		t.Fatalf("a listing not on sale: %v", err)
	}
	if _, err := s.a.Cart(ctx, s.Tenant, buyer, nil); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("a refused first line opened a cart: %v", err)
	}
	for _, q := range []int{0, -1, orders.MaxLineQuantity + 1} {
		if _, err := s.a.PutInCart(ctx, s.Tenant, buyer, mug.listing, q); !errors.Is(err,
			orders.ErrBad) {
			t.Errorf("a quantity of %d: %v", q, err)
		}
	}
	s.put(t, buyer, mug, orders.MaxLineQuantity)
	// a full cart (its counter at the bound, as MaxCartLines lines leave it) takes no new line,
	// but changes the quantity of one it has, and gives one up
	s.Exec(t, `UPDATE orders.carts SET line_count = $2 WHERE tenant_id = $1`, s.Tenant,
		orders.MaxCartLines)
	if _, err := s.a.PutInCart(ctx, s.Tenant, buyer, more.listing, 1); refused(err) !=
		orders.CartFull {
		t.Fatalf("a line past the bound: %v", err)
	}
	s.put(t, buyer, mug, 3)
	get(s.a.RemoveFromCart(ctx, s.Tenant, buyer, mug.listing))(t)
	if c := get(s.a.Cart(ctx, s.Tenant, buyer, nil))(t); c.Cart.LineCount !=
		orders.MaxCartLines-1 || len(c.Lines) != 0 {
		t.Fatalf("%+v", c)
	}
}

// The sequential path (a statement a round trip, savepoints sent one by one) places the same
// order, answers a retry the same way and refuses the same checkouts as the wire path, the
// PriceChanged that a statement after the block prices included.
func TestTheSequentialPathChecksOutAsTheWirePathDoes(t *testing.T) {
	t.Parallel()
	s := newShop(t)
	other := s.seller(t, "other")
	its := story{mug: s.items(t, "Mug", 10, 1999)[0], tee: s.items(t, "Tee", 2, 2500)[0]}
	its.otherMug = s.offer(t, other, its.mug, 1800, 5)
	s.promotion(t, get(pricing.Fixed(300))(t), nil, "SAVE3", nil, 1)
	wire := its.tell(t, s, s.a, "wire")
	sequential := its.tell(t, s, app.New(s.d.PlatformSequential(t, platform.RoleApp)),
		"sequential")
	if !slices.Equal(wire, sequential) {
		t.Fatalf("the wire path told\n%v\nthe sequential path\n%v", wire, sequential)
	}
	want := []string{"replayed false: 3 lines", "replayed true: 3 lines"}
	if n := len(wire); !strings.HasPrefix(wire[0], want[0]) ||
		!strings.HasPrefix(wire[1], want[1]) ||
		wire[n-3] != fmt.Sprintf("stale: orders.Refusal %d", orders.CartChanged) ||
		wire[n-2] != fmt.Sprintf("short: inventory.Refusal %d", inventory.OutOfStock) ||
		wire[n-1] != "repriced: orders: the cart costs another amount than the buyer agreed to: "+
			"it costs 1999 EUR now" {
		t.Fatalf("the story is not the one told: %q", wire)
	}
}

// story is the items of a checkout story, which two paths tell in one shop, each with buyers of
// its own: the tee has stock for the order of each.
type story struct{ mug, tee, otherMug item }

// tell checks out a cart of two sellers with a coupon, retries it, and is refused three times; it
// tells what each step answered, without the ids the shop chose.
func (its story) tell(t *testing.T, s *shop, a *app.App, who string) (story []string) {
	t.Helper()
	buyer := s.Party(t, who)
	rev := s.fill(t, buyer, cartLine{its.mug, 3}, cartLine{its.tee, 1}, cartLine{its.otherMug, 2})
	r := request(t, "story", rev, "SAVE3", eur(t, 3*1999+2500+2*1800-300))
	for range 2 {
		placed := get(a.Checkout(ctx, s.Tenant, buyer, r))(t)
		o := placed.Order
		story = append(story, fmt.Sprintf("replayed %v: %d lines, %d - %d = %d", placed.Replayed,
			o.LineCount, o.SubtotalMinor, o.DiscountMinor, o.TotalMinor))
	}
	page := get(a.Order(ctx, s.Tenant, buyer, get(a.Checkout(ctx, s.Tenant, buyer,
		r))(t).Order.PublicID))(t)
	for _, l := range page.Lines {
		story = append(story, fmt.Sprintf("%s x%d at %d less %d and %d: %d", l.Title[:3],
			l.Quantity, l.UnitPriceMinor, l.UnitDiscountMinor, l.CouponDiscountMinor, l.TotalMinor))
	}
	for _, so := range page.Suborders {
		story = append(story, fmt.Sprintf("suborder of %d lines: %d", so.LineCount, so.TotalMinor))
	}
	for _, e := range page.Events {
		story = append(story, fmt.Sprintf("event %d: %s", e.Sequence, e.Kind))
	}
	late := s.Party(t, who+" late")
	// the tee has a unit left, or none: two are short either way
	for _, c := range []struct {
		key string
		rev int64
	}{{"stale", s.put(t, late, its.tee, 2) - 1}, {"short", s.put(t, late, its.tee, 2)}} {
		_, err := a.Checkout(ctx, s.Tenant, late, request(t, c.key, c.rev, "", eur(t, 5000)))
		story = append(story, fmt.Sprintf("%s: %T %v", c.key, refused(err), refused(err)))
	}
	repriced := s.Party(t, who+" repriced")
	_, err := a.Checkout(ctx, s.Tenant, repriced, request(t, "repriced",
		s.put(t, repriced, its.mug, 1), "", eur(t, 1998)))
	return append(story, fmt.Sprintf("repriced: %v", err))
}

// The workflow is enqueued by the checkout's own transaction: when that does not commit, there is
// none, and the checkout that then places the order enqueues its one.
func TestACheckoutThatDoesNotCommitEnqueuesNothing(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	sold := w.shopper(t, "TENOFF", map[int]int64{0: 1})
	err := w.db.Write(ctx, w.Tenant, func(p *sqlgen.Pipeline) error {
		_, err := app.QueueCheckout(p, w.Tenant, sold.buyer, sold.request)
		// a step of the same transaction that fails, after the checkout's
		payments.In(p, w.Tenant).Move(payments.Change{To: payments.Authorized, Amount: sold.shown})
		return err
	})
	if r, _ := payments.AsRefusal(err); r != payments.Stale {
		t.Fatalf("%v, want the failure of the step after the checkout", err)
	}
	if f := w.footprint(t, sold.buyer, "sale-0"); f != (footprint{}) {
		t.Fatalf("the transaction left %+v", f)
	}
	for range 2 { // and its replay enqueues no second one
		get(w.a.Checkout(ctx, w.Tenant, sold.buyer, sold.request))(t)
		if f := w.footprint(t, sold.buyer, "sale-0"); f != (footprint{1, 1, 1, 1, 1}) {
			t.Fatalf("the checkout left %+v", f)
		}
	}
}
