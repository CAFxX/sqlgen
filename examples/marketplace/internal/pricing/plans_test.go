package pricing_test

import (
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What pricing reads must not depend on what the planner knows of the marketplace (ARCHITECTURE
// 7.5): a quote composes the published offers with their prices and promotions, the statement a
// planner without statistics is most likely to turn into a join that runs again for every row.
func TestPricingWorkGrowsWithTheDataWhateverThePlannerKnows(t *testing.T) {
	t.Parallel()
	testpg.WorkGrowsWithTheData(t, `SELECT
		(SELECT count(*) FROM sellers.listings WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.promotions WHERE tenant_id = $1) +
		(SELECT count(*) FROM pricing.coupons WHERE tenant_id = $1)`,
		func(tb testing.TB, d *testpg.DB, tn seed.Tenant) map[string]testpg.ReadCase {
			tb.Helper()
			code, err := pricing.ParseCouponCode(tn.Coupons[0])
			if err != nil {
				tb.Fatal(err)
			}
			some := tn.Listings[:min(len(tn.Listings), pricing.MaxQuoteListings)]
			// a listing with a history: the seeder gives one to every seventh
			history := tn.Listings[0]
			now := time.Now()
			quote := func(at time.Time, listings []int64) testpg.ReadCase {
				return func(p *runtime.Pipeline) error {
					_, err := pricing.In(p, tn.ID).Quote(at, listings)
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
			}
		})
}
