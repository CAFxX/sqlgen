package pricing_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// A quote costs what the listings quoted cost, whatever the planner knows of the marketplace: its
// work is bounded per quoted listing, not per row of the marketplace as the bound of
// TestCommerceWorkGrowsWithTheDataWhateverThePlannerKnows is (which would let a quote read every
// row of a marketplace of any size, 150 units each). It is measured in marketplaces of 180, 720
// and 1440 listings, in every state of the planner's knowledge: each is held to perListing for
// each quoted listing, and to the work of each smaller one (twice it, and a listing's worth), so
// work that grows with the marketplace fails between any two sizes.
//
// Quoted with what it knows, a listing costs about 30 units. A planner that believes the listings
// fit in a few pages (it has no statistics, or knows them only as empty) may find a quoted listing
// by scanning the tenant's listings in an index that does not lead with the key, which costs the
// marketplace: listings_by_seller had the state as a key column, and a skip scan over the sellers
// of the published listings cost 747 units in 720 listings. With the state only included, that
// index offers no search the key does not do better (measured: at most 213 units, in 180
// listings, and about 30 in 720 and 1440). Promotions that ended or need a coupon grow with the
// marketplace too (20 per listing of a seller), and a quote does not read them: it tries only the
// active promotions that apply by themselves, which are at most MaxAutomaticPromotions.
func TestQuoteWorkIsPerQuotedListing(t *testing.T) {
	t.Parallel()
	const perListing = 400
	for _, k := range []testpg.Knowledge{testpg.Nothing, testpg.Emptiness, testpg.Predecessors,
		testpg.Everything} {
		t.Run(k.String(), func(t *testing.T) {
			t.Parallel()
			// the work of quoting one listing, and 150 (of the 180 of the smallest marketplace)
			work := func(listingsPerSeller int) (w [2]float64, marketplace int) {
				d := testpg.Fresh(t)
				tn := d.MarketplaceOf(t, k, listingsPerSeller)
				past(t, d, tn.ID, 20*listingsPerSeller, k == testpg.Everything)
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
			var w [3][2]float64
			var listings [3]int
			for i, perSeller := range []int{30, 120, 240} {
				w[i], listings[i] = work(perSeller)
			}
			t.Logf("1 and 150 quoted: %v units of work in %v listings", w, listings)
			for i, quoted := range []int{1, 150} {
				for size := range w {
					if bound := float64(perListing * quoted); w[size][i] > bound {
						t.Errorf("%d quoted listings in %d: %.0f units of work, want at most %.0f",
							quoted, listings[size], w[size][i], bound)
					}
					for smaller := range size {
						if few, many := w[smaller][i], w[size][i]; many > 2*few+perListing {
							t.Errorf("%d quoted listings: %.0f units of work in %d listings, "+
								"%.0f in %d", quoted, few, listings[smaller], many, listings[size])
						}
					}
				}
			}
		})
	}
}

// past adds n promotions that a quote never applies (ended, or needing a coupon) to the tenant's
// marketplace, as the owner, and has the planner learn of them when it knows everything.
func past(t *testing.T, d *testpg.DB, tenant platform.TenantID, n int, analyze bool) {
	t.Helper()
	tx, err := d.Open(t, platform.RoleOwner, false).Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`SELECT set_config('app.tenant_id', $1, true)`,
		fmt.Sprint(int64(tenant))); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO pricing.promotions (tenant_id, name, kind, percent_bps,
			needs_coupon, period, status)
		SELECT $1::bigint, 'Past ' || i, 'percent', 100, i % 2 = 0,
			tstzrange(now() - interval '30 days', NULL),
			CASE WHEN i % 2 = 1 THEN 'ended' ELSE 'active' END
		FROM generate_series(1, $2::int) AS i`, int64(tenant), n); err != nil {
		t.Fatal(err)
	}
	if analyze {
		if _, err := tx.Exec(`ANALYZE pricing.promotions`); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
