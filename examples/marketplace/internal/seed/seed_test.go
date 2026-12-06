package seed_test

import (
	"context"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// The seeded marketplaces are what the other tests (and a demo) stand on: hundreds of products,
// sellers with live listings, drafts that cannot go live, and the same data for the same spec.
func TestSeededDataset(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ts := d.Seeded(t)
	if len(ts) != 2 {
		t.Fatalf("%d tenants, want 2", len(ts))
	}
	op := d.Open(t, "marketplace_operator", true)
	for _, tn := range ts {
		var products, active, variants, listings, sellers, values int
		if err := op.QueryRow(`
			SELECT (SELECT count(*) FROM catalog.products WHERE tenant_id = $1),
			       (SELECT count(*) FROM catalog.products WHERE tenant_id = $1
			       AND status = 'active'),
			       (SELECT count(*) FROM catalog.variants WHERE tenant_id = $1),
			       (SELECT count(*) FROM sellers.listings WHERE tenant_id = $1
			       AND state = 'published'),
			       (SELECT count(*) FROM sellers.sellers WHERE tenant_id = $1
			       AND status = 'active'),
			       (SELECT count(*) FROM catalog.product_attribute_values WHERE tenant_id = $1)`,
			int64(tn.ID)).
			Scan(&products, &active, &variants, &listings, &sellers, &values); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: %d products (%d active), %d variants, %d attribute values, %d sellers, %d "+
			"live listings", tn.Slug, products, active, variants, values, sellers, listings)
		if products < 100 || active != products-2 || variants < products || sellers != 6 ||
			listings != len(tn.Listings) || listings != 6*30 {
			t.Errorf("%s: unexpected shape", tn.Slug)
		}
		if tn.DraftMissingAttribute == 0 || tn.DraftNoVariant == 0 || len(tn.SKUs) == 0 ||
			len(tn.Categories) != 33 {
			t.Errorf("%s: incomplete result %+v", tn.Slug, tn.DraftNoVariant)
		}
	}
}

// Same spec, same shop: two runs differ only by the tenant slug and the ids.
func TestSeedIsDeterministic(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t) // the tenants it seeds have fixed slugs
	op := d.Platform(t, "marketplace_operator")
	spec := seed.Spec{Seed: 99, Tenants: 1, ProductsPerLeaf: 2, Sellers: 2, ListingsPerSeller: 5}
	var runs [2]seed.Tenant
	for i := range runs {
		spec.Namespace = []string{"first-", "second-"}[i]
		ts, err := seed.Run(context.Background(), op, spec)
		if err != nil {
			t.Fatal(err)
		}
		runs[i] = ts[0]
	}
	if !slices.Equal(runs[0].SKUs, runs[1].SKUs) {
		t.Fatalf("the same spec gave different variants:\n%v\n%v", runs[0].SKUs, runs[1].SKUs)
	}
	if !slices.Equal(slices.Sorted(maps.Keys(runs[0].Products)), slices.Sorted(
		maps.Keys(runs[1].Products))) {
		t.Fatal("the same spec gave different products")
	}
}
