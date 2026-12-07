package app_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What pricing and inventory read must not depend on what the planner knows of the marketplace
// (ARCHITECTURE 7.5): a quote composes the published offers with their prices and promotions, the
// statement a planner without statistics is most likely to turn into a join that runs again for
// every row. The writes are not measured here: they run under the locks of what they touch, and
// their plans are the same few index probes whatever the statistics say. The two modules' reads
// share the marketplaces (one per state of the planner's knowledge: seeding is what a state costs),
// which is why they are measured here and not in either module's tests; the quote's work per quoted
// listing is pricing's own (TestQuoteWorkIsPerQuotedListing).
func TestCommerceWorkGrowsWithTheDataWhateverThePlannerKnows(t *testing.T) {
	t.Parallel()
	testpg.WorkGrowsWithTheData(t, `SELECT
		(SELECT count(*) FROM sellers.listings WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.promotions WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.coupons WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.stock_items WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.stock_movements WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.reservations WHERE tenant_id = $1)`,
		func(tb testing.TB, d *testpg.DB, tn seed.Tenant) map[string]testpg.ReadCase {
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
			quote := func(at time.Time, listings []int64) testpg.ReadCase {
				return func(p *runtime.Pipeline) error {
					_, err := pricing.In(p, tn.ID).Quote(pricing.At(at), listings)
					return err
				}
			}
			stock := func(variants []int64) testpg.ReadCase {
				return func(p *runtime.Pipeline) error {
					_, err := inventory.In(p, tn.ID).StockOf(variants)
					return err
				}
			}
			return map[string]testpg.ReadCase{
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
