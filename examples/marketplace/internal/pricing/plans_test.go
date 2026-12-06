package pricing_test

import (
	"context"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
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

// A quote costs what the listings quoted cost, whatever the planner knows of the marketplace: its
// work is bounded per quoted listing, not per row of the marketplace as the bound above is (which
// would let a quote read every row of a marketplace of any size, 150 units each). When the planner
// has never seen the tables its work is about 30 per quoted listing in marketplaces of 180 and of
// 1440 listings alike (measured: 32 and 28), and the two sizes are compared. When it knows the
// tables are tiny it may read a whole table, a few hundred rows at most before an index is the
// cheaper plan, once for each quoted listing (measured: 51 and 200 per listing).
func TestQuoteWorkIsPerQuotedListing(t *testing.T) {
	t.Parallel()
	const perListing = 400
	for _, k := range []testpg.Knowledge{testpg.Nothing, testpg.Everything} {
		t.Run(k.String(), func(t *testing.T) {
			t.Parallel()
			// the work of quoting one listing, and 150 (of the 180 of the smaller marketplace)
			work := func(listingsPerSeller int) (w [2]float64, marketplace int) {
				d := testpg.Fresh(t)
				tn := d.MarketplaceOf(t, k, listingsPerSeller)
				db, recorded := d.PlatformRecording(t, platform.RoleApp)
				explain := d.Explainer(t, tn.ID, testpg.PlanLimit)
				for i, quoted := range []int{1, 150} {
					if err := db.Read(context.Background(), tn.ID, func(p *runtime.Pipeline) error {
						_, err := pricing.In(p, tn.ID).Quote(time.Now(), tn.Listings[:quoted])
						return err
					}); err != nil {
						t.Fatal(err)
					}
					for _, q := range recorded.Take() {
						w[i] = max(w[i], explain(q).Work)
					}
				}
				return w, len(tn.Listings)
			}
			few, fewListings := work(30)
			many, manyListings := work(240)
			t.Logf("1 and 150 quoted: %.0f and %.0f units of work in %d listings, "+
				"%.0f and %.0f in %d", few[0], few[1], fewListings, many[0], many[1], manyListings)
			for i, quoted := range []int{1, 150} {
				if bound := float64(perListing * quoted); few[i] > bound || many[i] > bound {
					t.Errorf("%d quoted listings: %.0f and %.0f units of work, want at most %.0f",
						quoted, few[i], many[i], bound)
				}
				if k == testpg.Nothing && many[i] > 2*few[i]+perListing {
					t.Errorf("%d quoted listings: %.0f units of work in %d listings, %.0f in %d",
						quoted, few[i], fewListings, many[i], manyListings)
				}
			}
		})
	}
}
