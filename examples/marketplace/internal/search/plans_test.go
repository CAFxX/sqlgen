package search_test

import (
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What a search reads must not depend on what the planner knows of the marketplace. A planner that
// has no statistics (a marketplace that went on sale after the last ANALYZE, a database nothing
// analyzed yet) counts one row for every table; a statement that leaves it to join the matches of
// a search with the offers then runs them again for every row, and a page took a minute.

func TestSearchWorkGrowsWithTheDataWhateverThePlannerKnows(t *testing.T) {
	t.Parallel()
	testpg.WorkGrowsWithTheData(t, `SELECT
		(SELECT count(*) FROM catalog.products WHERE tenant_id = $1) +
		(SELECT count(*) FROM catalog.variants WHERE tenant_id = $1) +
		(SELECT count(*) FROM catalog.product_attribute_values WHERE tenant_id = $1) +
		(SELECT count(*) FROM sellers.listings WHERE tenant_id = $1)`,
		func(tb testing.TB, d *testpg.DB, tn seed.Tenant) map[string]testpg.ReadCase {
			cases := map[string]testpg.ReadCase{}
			for name, r := range searches(tb, d, tn.Categories["electronics"]) {
				cases[name] = func(p *runtime.Pipeline) error {
					search.In(p, tn.ID).Search(r)
					return nil
				}
			}
			return cases
		})
}

// searches are one of each kind: every filter, every facet, and the ends of the price range.
func searches(t testing.TB, d *testpg.DB, electronics int64) map[string]search.Request {
	t.Helper()
	atLeast := func(n float64) *platform.Decimal { return decimal(t, &n) }
	storage, err := catalog.InRange("memory_gb", atLeast(8), nil)
	if err != nil {
		t.Fatal(err)
	}
	system, err := catalog.HasOption("os", "ios", "android")
	if err != nil {
		t.Fatal(err)
	}
	category := d.PublicID(t, "catalog.categories", electronics)
	highest, middle := int64(1_000_000_000_000_000), int64(20_000)
	return map[string]search.Request{
		"everything":        {},
		"every filter":      demanding(t, d, electronics),
		"no price in range": request(t, search.Params{MinPrice: &highest}),
		"one price":         request(t, search.Params{MinPrice: &middle, MaxPrice: &middle}),
		"words and range": request(t, search.Params{Text: "the", Sort: search.Relevance,
			Attributes: []catalog.AttributeFilter{storage}}),
		"brands, attributes, category": request(t, search.Params{Category: &category,
			Brands: []string{"nordlux", "helix"}, Sort: search.Title,
			Attributes: []catalog.AttributeFilter{storage, system}}),
	}
}
