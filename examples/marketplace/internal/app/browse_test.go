package app_test

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// onSale lists the public ids of products of the marketplace that are active, the bundles first.
func onSale(t *testing.T, d *testpg.DB, tn seed.Tenant) []platform.PublicID {
	t.Helper()
	var ids []platform.PublicID
	for _, category := range []string{"bundles", "laptops", "keyboards", "smartphones", "fiction"} {
		for _, slug := range tn.ByCategory[category][:2] {
			ids = append(ids, d.PublicID(t, "catalog.products", tn.Products[slug]))
		}
	}
	return ids
}

// A category page and a product page read four modules' data on one snapshot in ONE network round
// trip (the product page forwarding the id it resolved from the public one into eight further
// reads), and the sequential path returns the same pages.
func TestPagesAreOneRoundTripOnOneSnapshot(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, turns := application(t)
	tn := d.Seeded(t)[0]
	seq := app.New(d.PlatformSequential(t, platform.RoleApp))
	electronics := d.PublicID(t, "catalog.categories", tn.Categories["electronics"])
	category, err := search.NewRequest(search.Params{Category: &electronics, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	products := onSale(t, d, tn)

	var listing app.SearchPage
	if got := turnsOf(t, turns, func(int) {
		if listing, err = a.Search(ctx, tn.ID, category); err != nil {
			t.Fatal(err)
		}
	}); got != 1 {
		t.Errorf("the category page took %d round trips, want 1", got)
	}
	if listing.Marketplace.Slug != tn.Slug || len(listing.Breadcrumb) != 1 ||
		len(listing.Subcategories) != 5 || len(listing.Results.Hits) != 20 ||
		listing.Results.Next == "" {
		t.Fatalf("category page: %q, %d crumbs, %d subcategories, %d hits",
			listing.Marketplace.Slug, len(listing.Breadcrumb), len(listing.Subcategories),
			len(listing.Results.Hits))
	}
	if s, err := seq.Search(ctx, tn.ID, category); err != nil || !reflect.DeepEqual(listing, s) {
		t.Fatalf("the sequential path returns another category page: %v", err)
	}

	if got := turnsOf(t, turns, func(i int) {
		// another product warms up: the measured run resolves an id it has not seen
		if _, err := a.ProductPage(ctx, tn.ID, products[i]); err != nil {
			t.Fatal(err)
		}
	}); got != 1 {
		t.Errorf("a product page took %d round trips, want 1", got)
	}
	var bundles, related int
	for i, id := range products {
		w, err := a.ProductPage(ctx, tn.ID, id)
		if err != nil {
			t.Fatal(err)
		}
		s, err := seq.ProductPage(ctx, tn.ID, id)
		if err != nil || !reflect.DeepEqual(w, s) {
			t.Fatalf("product %d: the sequential path returns another page (%v):\n%+v\n%+v",
				i, err, w, s)
		}
		if w.Product.PublicID != id || len(w.Breadcrumb) == 0 || len(w.Variants) == 0 ||
			len(w.Images) == 0 || w.Breadcrumb[len(w.Breadcrumb)-1].Slug == "" ||
			!slices.IsSortedFunc(w.Offers, func(x, y sellers.ProductOffer) int {
				return int(x.PriceMinor - y.PriceMinor)
			}) {
			t.Fatalf("product page %d: %+v", i, w)
		}
		bundles += len(w.Components)
		related += len(w.Related)
	}
	if bundles == 0 || related == 0 {
		t.Errorf("the products tried have %d components and %d relations: too few", bundles,
			related)
	}
	if st := db.Stats(); st.SequentialPipelines != 0 || st.WirePipelines == 0 {
		t.Errorf("fast path counters: %+v", st)
	}
}

// What a page's subject names must be the marketplace's own and on sale: anything else is
// ErrNotFound, also for a role that bypasses row-level security (the statements carry the tenant),
// and what a page shows belongs to the marketplace.
func TestPagesStayInsideTheMarketplace(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, _, _ := application(t)
	unguarded := app.New(d.Platform(t, platform.RoleOperator)) // BYPASSRLS
	ts := d.Seeded(t)
	mine, theirs := ts[0], ts[1]
	op := d.Open(t, platform.RoleOperator, false)
	var retired platform.PublicID
	if err := op.QueryRow(`SELECT public_id FROM catalog.products
		WHERE tenant_id = $1 AND status <> 'active' LIMIT 1`, int64(mine.ID)).Scan(
		&retired); err != nil {
		t.Fatalf("the seed has no product off sale: %v", err)
	}
	for _, id := range onSale(t, d, mine) {
		x, err := a.ProductPage(ctx, mine.ID, id)
		if err != nil {
			t.Fatal(err)
		}
		y, err := unguarded.ProductPage(ctx, mine.ID, id)
		if err != nil || !reflect.DeepEqual(x, y) {
			t.Fatalf("a product page leans on row-level security (%v):\n%+v\n%+v", err, x, y)
		}
	}
	foreignProduct := onSale(t, d, theirs)[0]
	foreignCategory := d.PublicID(t, "catalog.categories", theirs.Categories["computers"])
	foreignSearch, err := search.NewRequest(search.Params{Category: &foreignCategory})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []*app.App{a, unguarded} {
		for name, id := range map[string]platform.PublicID{
			"another marketplace's": foreignProduct, "off sale": retired, "nobody's": {1},
		} {
			if page, err := a.ProductPage(ctx, mine.ID, id); !errors.Is(err, app.ErrNotFound) {
				t.Errorf("a product that is %s: %v, %+v", name, err, page)
			}
		}
		if page, err := a.Search(ctx, mine.ID, foreignSearch); !errors.Is(err, app.ErrNotFound) {
			t.Errorf("another marketplace's category: %v, %+v", err, page)
		}
		if _, err := a.ProductPage(ctx, platform.TenantID(1<<40),
			foreignProduct); !errors.Is(err, app.ErrNotFound) {
			t.Errorf("a marketplace that does not exist: %v", err)
		}
	}
}
