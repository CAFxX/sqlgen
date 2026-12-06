package sellers_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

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

// A price range admits no negative bound and is never empty.
func TestPriceRange(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 1))
	for range 2000 {
		var lo, hi *int64
		draw := func() *int64 {
			if r.IntN(3) == 0 {
				return nil
			}
			v := r.Int64N(20) - 5
			return &v
		}
		lo, hi = draw(), draw()
		_, err := sellers.NewPriceRange(lo, hi)
		bad := lo != nil && *lo < 0 || hi != nil && *hi < 0 || lo != nil && hi != nil && *lo > *hi
		if bad != errors.Is(err, sellers.ErrBadPriceRange) || !bad && err != nil {
			t.Fatalf("NewPriceRange(%v, %v) = %v, want refusal %v", show(lo), show(hi), err, bad)
		}
	}
}

func publishedCount(t *testing.T, op *sql.DB, tenant platform.TenantID, seller int64) (n int) {
	t.Helper()
	if err := op.QueryRow(`SELECT count(*) FROM sellers.listings WHERE tenant_id = $1
		AND seller_id = $2 AND state = 'published'`, int64(tenant), seller).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// pausedListing pauses one published listing of the seller and returns its id: a listing that
// Publish can put live again.
func pausedListing(t *testing.T, op *sql.DB, tenant platform.TenantID, seller int64) (id int64) {
	t.Helper()
	if err := op.QueryRow(`UPDATE sellers.listings SET state = 'paused' WHERE tenant_id = $1
		AND id = (SELECT id FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
		AND state = 'published' ORDER BY id LIMIT 1) RETURNING id`,
		int64(tenant), seller).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func sellerStatus(t *testing.T, op *sql.DB, tenant platform.TenantID, seller int64) (s string) {
	t.Helper()
	if err := op.QueryRow(`SELECT status FROM sellers.sellers WHERE tenant_id = $1 AND id = $2`,
		int64(tenant), seller).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func show(p *int64) string {
	if p == nil {
		return "nil"
	}
	return fmt.Sprint(*p)
}

// Sellers: suspension must be explained, suspending pauses the listings and nothing is published
// for a seller that is not active (a rule of the module's statements, not a constraint: see the
// last case), and a listing is published only for an active seller and a variant the catalog
// offers.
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
	published := int64(publishedCount(t, op, tn.ID, seller))

	t.Run("suspending pauses the listings and nothing is published behind the seller",
		func(t *testing.T) {
			var suspension *sellers.Suspension
			if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
				suspension = sellers.In(p, tn.ID).Suspend(seller, "chargebacks")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			paused := ok(t, suspension.Paused)
			status, left := sellerStatus(t, op, tn.ID, seller), publishedCount(t, op, tn.ID, seller)
			if paused != published || status != "suspended" || left != 0 {
				t.Fatalf("paused %d of %d listings, seller %s, %d still published", paused,
					published, status, left)
			}
			var again *runtime.SliceFuture[sellers.PublishedListing]
			if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
				again = sellers.In(p, tn.ID).Publish([]int64{live})
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if got := ok(t, again.Get); len(got) != 0 {
				t.Fatalf("published %v for a suspended seller", got)
			}
			// suspending again finds no active seller: the pipeline fails and nothing changes
			err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
				sellers.In(p, tn.ID).Suspend(seller, "again")
				return nil
			})
			var ae *runtime.AssertionError
			if !errors.As(err, &ae) || ae.Label != "suspend seller" {
				t.Fatalf("suspending twice: %v", err)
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

	// No constraint says that a published listing needs an active seller, so a writer that goes
	// around the module (here the control plane, with plain SQL) can leave one behind. The
	// guarantee is the module's: Suspend pauses, Publish checks.
	t.Run("a writer around the module can suspend a seller and leave listings published",
		func(t *testing.T) {
			other := tn.Sellers[1]
			if publishedCount(t, op, tn.ID, other) == 0 {
				t.Fatal("the seller has no published listing: the test tests nothing")
			}
			if _, err := op.Exec(`UPDATE sellers.sellers SET status = 'suspended',
				suspended_reason = 'by hand', suspended_at = now() WHERE tenant_id = $1
				AND id = $2`, int64(tn.ID), other); err != nil {
				t.Fatal(err)
			}
			if publishedCount(t, op, tn.ID, other) == 0 {
				t.Fatal("the database paused the listings: ARCHITECTURE.md says it does not")
			}
		})
}

// An asking price is not written without its price history: a write queued without one fails its
// pipeline with ErrNoPriceHistory, and the asking price stays as it was.
func TestAskingPricesAreNotWrittenWithoutTheirHistory(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	shop := d.NewShop(t)
	listing := shop.Offers(t, shop.Product(t, "Lamp", 1000))[0].Listing
	var sku string
	if err := shop.DB().QueryRow(`SELECT seller_sku FROM sellers.listings WHERE id = $1`,
		listing).Scan(&sku); err != nil {
		t.Fatal(err)
	}
	db := d.Platform(t, platform.RoleApp)
	for name, write := range map[string]func(o sellers.Ops){
		"a change": func(o sellers.Ops) { o.ChangePrice(listing, 2000, nil) },
		"an import": func(o sellers.Ops) {
			o.ImportListings(shop.Seller, []sellers.ListingInput{{VariantSKU: sku, SellerSKU: sku,
				Condition: sellers.ConditionNew, PriceMinor: 2000}}, nil)
		},
	} {
		err := db.Write(context.Background(), shop.Tenant, func(p *runtime.Pipeline) error {
			write(sellers.In(p, shop.Tenant))
			return nil
		})
		if !errors.Is(err, sellers.ErrNoPriceHistory) {
			t.Errorf("%s without a history: %v", name, err)
		}
	}
	var asking int64
	if err := shop.DB().QueryRow(`SELECT price_minor FROM sellers.listings WHERE id = $1`,
		listing).Scan(&asking); err != nil || asking != 1000 {
		t.Fatalf("the asking price is %d after the refused writes: %v", asking, err)
	}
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
