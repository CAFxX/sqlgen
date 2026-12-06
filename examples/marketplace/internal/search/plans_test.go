package search_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What a search reads must not depend on what the planner knows of the marketplace. A planner that
// has no statistics (a marketplace that went on sale after the last ANALYZE, a database nothing
// analyzed yet) counts one row for every table; a statement that leaves it to join the matches of
// a search with the offers then runs them again for every row, and a page took a minute.

const (
	// workPerRow bounds the work of a statement by the rows of the marketplace it may read. The
	// statements do at most 80 units of work per row, whatever the planner knows; before they were
	// made independent of it, some did thousands per row, or ran out of time, in the states of
	// less knowledge.
	workPerRow = 150
	// planLimit cancels a statement that should have taken milliseconds.
	planLimit = 5 * time.Second
)

func TestSearchWorkGrowsWithTheDataWhateverThePlannerKnows(t *testing.T) {
	t.Parallel()
	for _, k := range []testpg.Knowledge{testpg.Nothing, testpg.Emptiness, testpg.Predecessors,
		testpg.Everything} {
		t.Run(k.String(), func(t *testing.T) {
			t.Parallel()
			d := testpg.Fresh(t)
			tn := d.Marketplace(t, k)
			rows := rowsOf(t, d, tn.ID)
			db, recorded := d.PlatformRecording(t, platform.RoleApp)
			explain := d.Explainer(t, tn.ID, planLimit)
			var worst float64
			for name, r := range searches(t, d, tn.Categories["electronics"]) {
				if err := db.Read(context.Background(), tn.ID, func(p *runtime.Pipeline) error {
					search.In(p, tn.ID).Search(r)
					return nil
				}); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				for _, q := range recorded.Take() {
					plan := explain(q)
					worst = max(worst, plan.Work)
					if plan.Work > workPerRow*float64(rows) {
						start := strings.Join(strings.Fields(q.SQL)[:6], " ")
						t.Errorf("%s with the planner knowing %v: %s...\n\tdid %.0f units of work "+
							"for %d rows (%v)", name, k, start, plan.Work, rows, plan.Took)
					}
				}
			}
			t.Logf("worst statement: %.0f units of work for %d rows", worst, rows)
		})
	}
}

// rowsOf counts the rows of the marketplace that a search reads.
func rowsOf(t testing.TB, d *testpg.DB, tenant platform.TenantID) (rows int) {
	t.Helper()
	err := d.Open(t, platform.RoleOperator, false).QueryRow(`SELECT
		(SELECT count(*) FROM catalog.products WHERE tenant_id = $1) +
		(SELECT count(*) FROM catalog.variants WHERE tenant_id = $1) +
		(SELECT count(*) FROM catalog.product_attribute_values WHERE tenant_id = $1) +
		(SELECT count(*) FROM sellers.listings WHERE tenant_id = $1)`, int64(tenant)).Scan(&rows)
	if err != nil || rows == 0 {
		t.Fatalf("%d rows: %v", rows, err)
	}
	return rows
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
