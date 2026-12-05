package sellers_test

import (
	"context"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

func ok[T any](t *testing.T, get func() (T, error)) T {
	t.Helper()
	v, err := get()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// storefrontPage reads one page of the storefront on db.
func storefrontPage(t *testing.T, db *platform.DB, tenant platform.TenantID,
	categories *runtime.Query, sort sellers.StorefrontSort, after sellers.StorefrontCursor,
	limit int) []sellers.StorefrontListing {
	t.Helper()
	var f *runtime.SliceFuture[sellers.StorefrontListing]
	if err := db.Read(context.Background(), tenant, func(p *runtime.Pipeline) error {
		f = sellers.In(p, tenant).Storefront(categories, sort, after, limit)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return ok(t, f.Get)
}

// The storefront statement composes three modules' contracts: catalog's variant cards and category
// subtree and tenants' party directory. It returns the oracle's rows in the oracle's order, page
// after page, for both sorts and with a category restriction, and the sequential path returns the
// identical rows.
func TestStorefrontComposesOtherModulesQueries(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	wire, sequential := d.Platform(t, platform.RoleApp), d.PlatformSequential(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	computers := catalog.CategorySubtree(tn.ID, tn.Categories["computers"])

	const live = `
		FROM sellers.listings l
		JOIN sellers.sellers s ON s.tenant_id = l.tenant_id AND s.id = l.seller_id
		AND s.status = 'active'
		JOIN catalog.variants v ON v.tenant_id = l.tenant_id AND v.id = l.variant_id
		JOIN catalog.products p ON p.tenant_id = v.tenant_id AND p.id = v.product_id
		AND p.status = 'active'
		WHERE l.tenant_id = $1 AND l.state = 'published'`
	oracle := func(sort, restrict string) []int64 {
		rows, err := op.Query(`SELECT l.id `+live+restrict+` ORDER BY `+sort, int64(tn.ID))
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			rows.Scan(&id)
			ids = append(ids, id)
		}
		return ids
	}
	inComputers := ` AND p.category_id IN (SELECT id FROM catalog.categories WHERE tenant_id = $1
		AND slug IN ('computers', 'laptops', 'monitors'))`

	for _, tc := range []struct {
		name       string
		categories *runtime.Query
		sort       sellers.StorefrontSort
		limit      int
		want       []int64
	}{
		{"price ascending", nil, sellers.PriceAsc, 37, oracle("l.price_minor, l.id", "")},
		{"price descending", nil, sellers.PriceDesc, 37, oracle("l.price_minor DESC, l.id DESC",
			"")},
		{"computers by price", &computers, sellers.PriceAsc, 3, oracle("l.price_minor, l.id",
			inComputers)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.want) < 5 {
				t.Fatalf("the oracle found %d listings: the case tests nothing", len(tc.want))
			}
			var onWire, onSequential []sellers.StorefrontListing
			var got []int64
			var cursor sellers.StorefrontCursor
			for {
				page := storefrontPage(t, wire, tn.ID, tc.categories, tc.sort, cursor, tc.limit)
				seq := storefrontPage(t, sequential, tn.ID, tc.categories, tc.sort, cursor,
					tc.limit)
				if !reflect.DeepEqual(page, seq) {
					t.Fatalf("the sequential path returns other rows than the wire path:\nwire "+
						"%+v\nseq  %+v", page[:min(2, len(page))], seq[:min(2, len(seq))])
				}
				onWire, onSequential = append(onWire, page...), append(onSequential, seq...)
				for _, l := range page {
					got = append(got, l.ListingID)
				}
				if len(page) < tc.limit {
					break
				}
				cursor = sellers.NextStorefrontCursor(page[len(page)-1], tc.sort)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("paged %d listings, oracle %d", len(got), len(tc.want))
			}
			// The documented columns of catalog's card and tenants' directory arrive filled.
			for _, l := range onWire {
				if l.Title == "" || l.ProductSlug == "" || l.SKU == "" || l.CategoryName == "" ||
					l.SellerName == "" || l.VariantID == 0 || l.ProductID == 0 ||
					l.CategoryID == 0 {
					t.Fatalf("a card column is empty: %+v", l)
				}
			}
			if tc.categories != nil {
				for _, l := range onWire {
					if l.CategoryName != "Laptops" && l.CategoryName != "Monitors" {
						t.Fatalf("a listing outside the category subtree: %+v", l)
					}
				}
			}
		})
	}
	if s := wire.Stats(); s.SequentialPipelines != 0 || s.WirePipelines == 0 {
		t.Errorf("the wire path fell back: %+v", s)
	}
}

// Sellers: suspension must be explained, a published listing needs an active seller at commit, and
// a listing is published only for an active seller and a variant the catalog offers.
func TestSellerAndListingInvariants(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	app := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	ctx := context.Background()
	seller := tn.Sellers[0]

	var live int64
	if err := op.QueryRow(
		`SELECT id FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
			AND state = 'published' LIMIT 1`, int64(tn.ID), seller).Scan(&live); err != nil {
		t.Fatal(err)
	}

	t.Run("a suspended seller cannot keep published listings", func(t *testing.T) {
		err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
			sellers.In(p, tn.ID).Suspend(seller, "chargebacks").AssertRows(1) // listings not paused
			return nil
		})
		if got := platform.Constraint(err); got != sellers.ConstraintNeedsActiveSeller {
			t.Fatalf("suspending without pausing: constraint %q (%v)", got, err)
		}
		var status string
		op.QueryRow(`SELECT status FROM sellers.sellers WHERE tenant_id = $1 AND id = $2`,
			int64(tn.ID), seller).Scan(&status)
		if status != "active" {
			t.Fatalf("the refused suspension left the seller %s", status)
		}
	})

	t.Run("suspension is explained", func(t *testing.T) {
		_, err := op.Exec(
			`UPDATE sellers.sellers SET status = 'suspended' WHERE tenant_id = $1 AND id = $2`,
			int64(tn.ID), tn.Sellers[1])
		if got := platform.Constraint(err); got != "sellers_suspension_is_explained" {
			t.Fatalf("constraint %q (%v)", got, err)
		}
	})

	t.Run("one location per seller, replaced when set again", func(t *testing.T) {
		if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
			sellers.In(p, tn.ID).SetFulfillmentLocation(runtime.Val(seller), "NL", "NH",
				"Amsterdam", "1011", "1 Canal Street").AssertRows(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var n int
		var city string
		op.QueryRow(
			`SELECT count(*), max(city) FROM sellers.fulfillment_locations WHERE tenant_id = $1
				AND seller_id = $2`, int64(tn.ID), seller).Scan(&n, &city)
		if n != 1 || city != "Amsterdam" {
			t.Fatalf("%d locations, city %q", n, city)
		}
	})

	t.Run("a seller sells a variant once per condition and uses a SKU once", func(t *testing.T) {
		var variant int64
		op.QueryRow(`SELECT variant_id FROM sellers.listings WHERE tenant_id = $1 AND id = $2`,
			int64(tn.ID), live).Scan(&variant)
		_, err := op.Exec(
			`INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku, condition,
				price_minor)
			SELECT tenant_id, seller_id, variant_id, 'ANOTHER', condition, 1 FROM sellers.listings
			WHERE tenant_id = $1 AND id = $2`, int64(tn.ID), live)
		if got := platform.Constraint(
			err); got != "listings_tenant_id_seller_id_variant_id_condition_key" {
			t.Fatalf("constraint %q (%v)", got, err)
		}
		_, err = op.Exec(
			`INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku, condition,
				price_minor)
			SELECT tenant_id, seller_id, variant_id, seller_sku, 'used', 1 FROM sellers.listings
			WHERE tenant_id = $1 AND id = $2`, int64(tn.ID), live)
		if got := platform.Constraint(err); got != "listings_tenant_id_seller_id_seller_sku_key" {
			t.Fatalf("constraint %q (%v)", got, err)
		}
		_, err = op.Exec(
			`UPDATE sellers.listings SET price_minor = -5 WHERE tenant_id = $1 AND id = $2`,
			int64(tn.ID), live)
		if got := platform.Constraint(err); got != "listings_price_minor_check" {
			t.Fatalf("constraint %q (%v)", got, err)
		}
	})
}

// A listing references a variant and a seller of its own marketplace only.
func TestSellerForeignKeysStayInsideTheTenant(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ts := d.Seeded(t)
	a, b := ts[0], ts[1]
	op := d.Open(t, platform.RoleOperator, false)

	var foreignVariant, foreignParty int64
	op.QueryRow(`SELECT id FROM catalog.variants WHERE tenant_id = $1 LIMIT 1`, int64(b.ID)).Scan(
		&foreignVariant)
	op.QueryRow(`SELECT party_id FROM sellers.sellers WHERE tenant_id = $1 LIMIT 1`,
		int64(b.ID)).Scan(&foreignParty)

	_, err := op.Exec(
		`INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku, condition,
			price_minor) VALUES ($1, $2, $3, 'X', 'new', 1)`,
		int64(a.ID), a.Sellers[0], foreignVariant)
	if got := platform.Constraint(err); got != "listings_tenant_id_variant_id_fkey" {
		t.Errorf("a listing of another marketplace's variant: constraint %q (%v)", got, err)
	}
	_, err = op.Exec(
		`INSERT INTO sellers.sellers (tenant_id, party_id, slug) VALUES ($1, $2, 'sneaky')`,
		int64(a.ID), foreignParty)
	if got := platform.Constraint(err); got != "sellers_tenant_id_party_id_fkey" {
		t.Errorf("a seller backed by another marketplace's party: constraint %q (%v)", got, err)
	}
}
