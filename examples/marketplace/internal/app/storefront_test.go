package app_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// A category page reads four modules' data (tenants, catalog twice, sellers composing catalog and
// tenants) on one snapshot in ONE network round trip; paging it gives the same pages on the
// sequential path.
func TestStorefrontPageIsOneRoundTripOnOneSnapshot(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, turns := application(t)
	tn := d.Seeded(t)[0]
	electronics := tn.Categories["electronics"]

	var page app.StorefrontPage
	got := turnsOf(t, turns, func(int) {
		var err error
		if page, err = a.Storefront(ctx, tn.ID, electronics, sellers.PriceAsc,
			sellers.StorefrontCursor{}, 25); err != nil {
			t.Fatal(err)
		}
	})
	if got != 1 {
		t.Errorf("the category page took %d round trips, want 1", got)
	}
	if page.Marketplace.Slug != tn.Slug || len(page.Breadcrumb) != 1 || len(page.Children) != 5 ||
		len(page.Listings) != 25 || !page.More {
		t.Fatalf("page: marketplace %q, %d crumbs, %d children, %d listings, more %v",
			page.Marketplace.Slug, len(page.Breadcrumb), len(page.Children), len(page.Listings),
			page.More)
	}

	seq := app.New(d.PlatformSequential(t, platform.RoleApp))
	var paged int
	var cursor sellers.StorefrontCursor
	for {
		w, err := a.Storefront(ctx, tn.ID, electronics, sellers.PriceDesc, cursor, 40)
		if err != nil {
			t.Fatal(err)
		}
		s, err := seq.Storefront(ctx, tn.ID, electronics, sellers.PriceDesc, cursor, 40)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(w, s) {
			t.Fatalf("the sequential path returns another page")
		}
		paged += len(w.Listings)
		if !w.More {
			break
		}
		cursor = w.Next
	}
	var inElectronics int
	d.Open(t, platform.RoleOperator, false).QueryRow(`
		SELECT count(*) FROM sellers.listings l
		JOIN sellers.sellers s ON s.tenant_id = l.tenant_id AND s.id = l.seller_id
		AND s.status = 'active'
		JOIN catalog.variants v ON v.tenant_id = l.tenant_id AND v.id = l.variant_id
		JOIN catalog.products p ON p.tenant_id = v.tenant_id AND p.id = v.product_id
		AND p.status = 'active'
		JOIN catalog.categories c ON c.tenant_id = p.tenant_id AND c.id = p.category_id
		WHERE l.tenant_id = $1 AND l.state = 'published' AND c.slug IN (SELECT slug
		FROM catalog.categories WHERE tenant_id = $1 AND id IN
			(WITH RECURSIVE t(id) AS (SELECT id FROM catalog.categories WHERE tenant_id = $1
			AND id = $2 UNION ALL SELECT c.id FROM catalog.categories c JOIN t ON c.tenant_id = $1
			AND c.parent_id = t.id) SELECT id FROM t))`,
		int64(tn.ID), electronics).Scan(&inElectronics)
	if paged != inElectronics {
		t.Errorf("paged %d listings, the database has %d", paged, inElectronics)
	}
	if st := db.Stats(); st.SequentialPipelines != 0 || st.WirePipelines == 0 {
		t.Errorf("fast path counters: %+v", st)
	}
}

// Suspending a seller is one transaction over sellers and audit: the seller, its listings and the
// audit entry change together; the storefront shows nothing of the seller; it comes back when
// reinstated and republished.
func TestSuspendSeller(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, turns := application(t)
	tn := d.SeedOne(t)
	seller := tn.Sellers[0]

	onStorefront := func() (n int) {
		var f *runtime.SliceFuture[sellers.StorefrontListing]
		if err := db.Read(ctx, tn.ID, func(p *runtime.Pipeline) error {
			f = sellers.In(p, tn.ID).Storefront(nil, sellers.PriceAsc, sellers.StorefrontCursor{},
				500)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rows, _ := f.Get()
		for _, r := range rows {
			if r.SellerSKU[:3] == "S01" {
				n++
			}
		}
		return n
	}
	before := onStorefront()
	if before == 0 {
		t.Fatal("seller 1 has no live listings: the test tests nothing")
	}
	var paused int64
	if got := turnsOf(t, turns, func(i int) {
		var err error
		if i == 0 {
			// The warm-up suspends another seller so that the measured run is the first one of this
			// seller.
			_, err = a.SuspendSeller(ctx, tn.ID, tn.Sellers[1], "warm-up", nil)
		} else {
			paused, err = a.SuspendSeller(ctx, tn.ID, seller, "chargebacks", nil)
		}
		if err != nil {
			t.Fatal(err)
		}
	}); got != 1 {
		t.Errorf("suspension took %d round trips, want 1", got)
	}
	if int(paused) != before || onStorefront() != 0 {
		t.Fatalf("paused %d of %d listings, %d still on the storefront", paused, before,
			onStorefront())
	}

	// A second suspension finds the seller already suspended and writes nothing.
	_, err := a.SuspendSeller(ctx, tn.ID, seller, "again", nil)
	var ae *runtime.AssertionError
	if !errors.As(err, &ae) || ae.Label != "suspend seller" {
		t.Fatalf("suspending twice: %v", err)
	}

	// Reinstated, its listings come back once published again.
	var ids []int64
	rows := d.Open(t, platform.RoleOperator, false)
	r, _ := rows.Query(
		`SELECT id FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
			AND state = 'paused'`, int64(tn.ID), seller)
	for r.Next() {
		var id int64
		r.Scan(&id)
		ids = append(ids, id)
	}
	r.Close()
	if err := db.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
		s := sellers.In(p, tn.ID)
		s.Activate(runtime.Val(seller)).AssertRows(1)
		s.Publish(ids).AssertRows(int64(len(ids)))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if after := onStorefront(); after != before {
		t.Fatalf("after reinstating: %d listings, want %d", after, before)
	}
}

// PublishListings is all or nothing: one listing that cannot go live aborts the whole batch.
func TestPublishListingsIsAllOrNothing(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, _ := application(t)
	tn := d.SeedOne(t)
	s := newSeller(t, a, tn.ID, "batch")

	var ids []int64
	for i := 0; i < 3; i++ {
		id, _ := listing(t, d, db, tn.ID, s.SellerID, tn.SKUs[20+i], 1000)
		ids = append(ids, id)
	}
	// one is already live: the batch below cannot publish it again
	if err := a.PublishListings(ctx, tn.ID, ids[:1], nil); err != nil {
		t.Fatal(err)
	}
	err := a.PublishListings(ctx, tn.ID, ids, nil)
	var ae *runtime.AssertionError
	if !errors.As(err, &ae) || ae.Label != "publish batch" || ae.Want != 3 || ae.Got != 2 {
		t.Fatalf("err = %v", err)
	}
	var live, entries int
	op := d.Open(t, platform.RoleOperator, false)
	op.QueryRow(
		`SELECT count(*) FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
			AND state = 'published'`, int64(tn.ID), s.SellerID).Scan(&live)
	op.QueryRow(
		`SELECT count(*) FROM audit.entries WHERE tenant_id = $1 AND action = 'listing.published'
			AND subject_id = ANY($2)`, int64(tn.ID), ids).Scan(&entries)
	if live != 1 || entries != 1 {
		t.Fatalf("the aborted batch left %d live listings and %d audit entries, want only the "+
			"first one's", live, entries)
	}
	if err := a.PublishListings(ctx, tn.ID, ids[1:], nil); err != nil {
		t.Fatalf("the remaining two: %v", err)
	}
}
