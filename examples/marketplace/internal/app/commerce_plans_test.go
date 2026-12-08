package app_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What pricing, inventory and orders read must not depend on what the planner knows of the
// marketplace (ARCHITECTURE 7.5): a quote composes the published offers with their prices and
// promotions, the statement a planner without statistics is most likely to turn into a join that
// runs again for every row; a cart page and a checkout compose them again, with the titles of the
// variants and the stock. The modules' reads share the marketplaces (one per state of the planner's
// knowledge: seeding is what a state costs), which is why they are measured here and not in any
// module's tests; the quote's work per quoted listing is pricing's own
// (TestQuoteWorkIsPerQuotedListing). The writes of a checkout are measured too: its guards and
// the statement that places the order read the cart and the prices again, under its locks. The
// checkout is rehearsed (rolled back) so that its statements are explained on the cart they read,
// and then placed, so that the order page has an order to read.
func TestCommerceWorkGrowsWithTheDataWhateverThePlannerKnows(t *testing.T) {
	t.Parallel()
	testpg.EachKnowledge(t, `SELECT
		(SELECT count(*) FROM sellers.listings WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.promotions WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.coupons WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.stock_items WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.stock_movements WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.reservations WHERE tenant_id = $1)`,
		func(t *testing.T, d *testpg.DB, tn seed.Tenant,
			run func(string, bool, func(*runtime.Pipeline))) {
			for name, read := range commerceReads(t, d, tn) {
				run(name, true, func(p *runtime.Pipeline) {
					if err := read(p); err != nil {
						t.Errorf("%s: %v", name, err)
					}
				})
			}
			buyCart(t, d, tn, run)
		})
}

// readCase queues the reads of one use of a module.
type readCase func(p *runtime.Pipeline) error

// commerceReads are the reads of pricing and inventory.
func commerceReads(tb testing.TB, d *testpg.DB, tn seed.Tenant) map[string]readCase {
	tb.Helper()
	code, err := pricing.ParseCouponCode(tn.Coupons[0])
	if err != nil {
		tb.Fatal(err)
	}
	holder, err := inventory.NewHolder("somebody")
	if err != nil {
		tb.Fatal(err)
	}
	some := tn.Listings[:min(len(tn.Listings), pricing.MaxQuoteListings)]
	// every listing has a history: its first period begins when it is imported
	history := tn.Listings[0]
	stocked, item := stockedVariants(tb, d.Open(tb, platform.RoleOperator, false), tn.ID)
	now := time.Now()
	quote := func(at time.Time, listings []int64) readCase {
		return func(p *runtime.Pipeline) error {
			_, err := pricing.In(p, tn.ID).Quote(pricing.At(at), listings)
			return err
		}
	}
	stock := func(variants []int64) readCase {
		return func(p *runtime.Pipeline) error {
			_, err := inventory.In(p, tn.ID).StockOf(variants)
			return err
		}
	}
	return map[string]readCase{
		"a quote of many listings now":   quote(now, some),
		"a quote of one listing":         quote(now, some[:1]),
		"a quote in the past":            quote(now.Add(-30*24*time.Hour), some),
		"a quote before the first price": quote(now.Add(-5*365*24*time.Hour), some),
		"price history": func(p *runtime.Pipeline) error {
			pricing.In(p, tn.ID).PriceHistory(history, pricing.MaxPage)
			return nil
		},
		"promotions": func(p *runtime.Pipeline) error {
			pricing.In(p, tn.ID).Promotions(0, pricing.MaxPage)
			return nil
		},
		"a coupon": func(p *runtime.Pipeline) error {
			pricing.In(p, tn.ID).Coupon(code)
			return nil
		},
		"the stock of many variants": stock(stocked),
		"the stock of one variant":   stock(stocked[:1]),
		"reconciliation": func(p *runtime.Pipeline) error {
			inventory.In(p, tn.ID).Reconcile(0, inventory.MaxPage)
			return nil
		},
		"the ledger of an item": func(p *runtime.Pipeline) error {
			inventory.In(p, tn.ID).Ledger(item, 0, inventory.MaxPage)
			return nil
		},
		"the reservations of a holder": func(p *runtime.Pipeline) error {
			inventory.In(p, tn.ID).ReservationsOf(holder)
			return nil
		},
	}
}

// buyCart fills a cart of many lines with stock, reads its page, rehearses its checkout, places it
// and reads the order's page.
func buyCart(t *testing.T, d *testpg.DB, tn seed.Tenant,
	run func(string, bool, func(*runtime.Pipeline))) {
	t.Helper()
	op := d.Open(t, platform.RoleOperator, false)
	var buyer int64
	if err := op.QueryRow(`INSERT INTO tenants.parties (tenant_id, kind, display_name)
		VALUES ($1, 'person', 'buyer') RETURNING id`, int64(tn.ID)).Scan(&buyer); err != nil {
		t.Fatal(err)
	}
	type sale struct{ listing, variant, seller int64 }
	rows, err := op.Query(`SELECT l.id, l.variant_id, l.seller_id FROM sellers.listings l
		JOIN catalog.variants v ON v.tenant_id = l.tenant_id AND v.id = l.variant_id
		JOIN catalog.products p ON p.tenant_id = v.tenant_id AND p.id = v.product_id
		WHERE l.tenant_id = $1 AND l.state = 'published' AND p.status = 'active'
		  AND l.price_minor <= $2
		ORDER BY l.id LIMIT 40`, int64(tn.ID), orders.MaxUnitPriceMinor)
	if err != nil {
		t.Fatal(err)
	}
	var sales []sale
	var stock []inventory.Line
	for rows.Next() {
		var s sale
		if err := rows.Scan(&s.listing, &s.variant, &s.seller); err != nil {
			t.Fatal(err)
		}
		sales = append(sales, s)
		stock = append(stock, inventory.Line{Variant: s.variant, Seller: s.seller, Quantity: 5})
	}
	if err := rows.Err(); err != nil || len(sales) < 10 {
		t.Fatalf("%d listings on sale: %v", len(sales), err)
	}
	lines, err := inventory.NewLines(stock...)
	if err != nil {
		t.Fatal(err)
	}
	// the receipt is not measured: explained after it ran, it would be a receipt told twice
	receive := func(p *runtime.Pipeline) error {
		_, err := inventory.In(p, tn.ID).Receive(lines, "for the cart")
		return err
	}
	err = d.Platform(t, platform.RoleApp).Write(t.Context(), tn.ID, receive)
	if err != nil {
		t.Fatal(err)
	}
	var revision *runtime.RowFuture[int64]
	run("filling a cart", false, func(p *runtime.Pipeline) {
		for _, s := range sales {
			var err error
			if revision, err = orders.In(p, tn.ID).PutInCart(buyer, s.listing, 1); err != nil {
				t.Fatal(err)
			}
		}
	})
	var total *runtime.RowFuture[orders.CartTotal]
	run("the cart page", true, func(p *runtime.Pipeline) {
		ord := orders.In(p, tn.ID)
		ord.Cart(buyer)
		ord.CartLines(buyer)
		total = ord.CartTotal(buyer, nil)
	})
	rev, err := revision.Get()
	if err != nil {
		t.Fatal(err)
	}
	shown, err := total.Get()
	if err != nil {
		t.Fatal(err)
	}
	key, err := orders.ParseIdempotencyKey("plans")
	if err != nil {
		t.Fatal(err)
	}
	due, err := orders.NewMoney(shown.TotalMinor, shown.Currency)
	if err != nil {
		t.Fatal(err)
	}
	r, err := orders.NewRequest(key, rev, nil, due)
	if err != nil {
		t.Fatal(err)
	}
	var order *runtime.RowFuture[orders.Order]
	checkout := func(p *runtime.Pipeline) {
		if order, err = app.QueueCheckout(p, tn.ID, buyer, r); err != nil {
			t.Fatal(err)
		}
	}
	run("a checkout", false, func(p *runtime.Pipeline) {
		checkout(p)
		p.Abort(testpg.Rehearsal)
	})
	run("a checkout placed", false, checkout)
	placed, err := order.Get()
	if err != nil {
		t.Fatal(err)
	}
	run("the order page", true, func(p *runtime.Pipeline) {
		ord := orders.In(p, tn.ID)
		ord.Order(buyer, placed.PublicID)
		ord.Suborders(buyer, placed.PublicID)
		ord.Lines(buyer, placed.PublicID)
		ord.Events(buyer, placed.PublicID)
	})
}

// stockedVariants are the variants (at most MaxLines) with stock and one stock item.
func stockedVariants(tb testing.TB, db *sql.DB, tenant platform.TenantID) (variants []int64,
	item int64) {
	tb.Helper()
	rows, err := db.Query(`SELECT id, variant_id FROM inventory.stock_items
		WHERE tenant_id = $1 ORDER BY id LIMIT $2`, int64(tenant), inventory.MaxLines)
	if err != nil {
		tb.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, variant int64
		if err := rows.Scan(&id, &variant); err != nil {
			tb.Fatal(err)
		}
		item = max(item, id)
		variants = append(variants, variant)
	}
	if err := rows.Err(); err != nil || len(variants) == 0 {
		tb.Fatalf("%d variants with stock: %v", len(variants), err)
	}
	return variants, item
}
