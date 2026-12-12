package app_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"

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

// A category page and a product page read four modules' data on one snapshot (the product page
// forwarding the id it resolved from the public one into eight further reads), and the sequential
// path returns the same pages.
func TestPagesAreTheSameOnBothPaths(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db := application(t)
	tn := d.Seeded(t)[0]
	seq := app.New(d.PlatformSequential(t, platform.RoleApp))
	electronics := d.PublicID(t, "catalog.categories", tn.Categories["electronics"])
	category, err := search.NewRequest(search.Params{Category: &electronics, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	products := onSale(t, d, tn)

	listing, err := a.Search(ctx, tn.ID, category)
	if err != nil {
		t.Fatal(err)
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
		bundles += len(w.Contents.Components)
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
	a, _ := application(t)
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

// Every statement of the product page runs rendered for its batch (an assertion, or the product's
// id forwarded from the statement before it), and each is prepared on the page's second call and
// only bound from then on (DOGFOOD 6): the server confirms each prepare once on the pool's one
// connection, and a warm call writes under half the bytes of the first.
func TestProductPageStatementsArePrepared(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	product := d.PublicID(t, "catalog.products", tn.Products[tn.ByCategory["bundles"][1]])
	var last atomic.Pointer[sqlgen.Trace]
	db, written := d.PlatformWritten(t, platform.RoleApp, true,
		sqlgen.WithObserver(func(tr *sqlgen.Trace) { last.Store(tr) }))
	a := app.New(db)
	var sizes []int64
	for call := range 3 {
		before := written()
		if _, err := a.ProductPage(ctx, tn.ID, product); err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, written()-before)
		tr := last.Load()
		texts := map[string]bool{}
		for _, st := range tr.Statements {
			texts[st.SQL] = true
			if st.Prepared != (call > 0) || st.Skipped {
				t.Fatalf("call %d: %s prepared %v, skipped %v", call+1, st.Name, st.Prepared,
					st.Skipped)
			}
		}
		prepares, want := db.Stats().InbandPrepares, uint64(len(texts))
		if call == 0 {
			want = 0
		}
		if !tr.Wire || len(tr.Statements) < 10 || prepares != want {
			t.Fatalf("call %d: wire %v, %d statements, %d texts, %d prepares", call+1, tr.Wire,
				len(tr.Statements), len(texts), prepares)
		}
	}
	if sizes[2]*2 >= sizes[0] {
		t.Fatalf("bytes written per call: %v", sizes)
	}
}

// Every part of a page comes from one snapshot: what commits while the page is being read does not
// show in the parts read after it. The page is held up half way, at the product's images, by a lock
// on their table; the writer holding it changes the offers, which are read last, and commits.
func TestPageIsOneSnapshot(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t) // the lock holds up every reader of the database
	s := d.NewShop(t)
	product := s.Product(t, "Changing", 100)
	public := d.PublicID(t, "catalog.products", product)
	a := app.New(d.Platform(t, platform.RoleApp))
	op := d.Open(t, platform.RoleOperator, false)
	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// the first read of a shape has the server describe its statements, which would wait for the
	// lock before the page's transaction began
	if _, err := a.ProductPage(deadline, s.Tenant, public); err != nil {
		t.Fatal(err)
	}
	writer, err := op.BeginTx(deadline, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.Exec(`LOCK TABLE catalog.product_images IN ACCESS EXCLUSIVE MODE`); err !=
		nil {
		t.Fatal(err)
	}
	var page app.ProductPage
	read := make(chan error, 1)
	go func() {
		var err error
		page, err = a.ProductPage(deadline, s.Tenant, public)
		read <- err
	}()
	for waiting := false; !waiting; {
		select {
		case err := <-read:
			t.Fatalf("the page did not wait for the lock: %v", err)
		default:
		}
		if err := op.QueryRowContext(deadline, `SELECT EXISTS (SELECT 1 FROM pg_locks l
			JOIN pg_database d ON d.oid = l.database AND d.datname = current_database()
			WHERE l.relation = 'catalog.product_images'::regclass AND NOT l.granted)`).Scan(
			&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.Exec(`UPDATE sellers.listings SET price_minor = 200
		WHERE tenant_id = $1`, int64(s.Tenant)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	if len(page.Offers) != 1 || page.Offers[0].PriceMinor != 100 {
		t.Errorf("offers read after the commit: %+v, want the price of the page's snapshot",
			page.Offers)
	}
}
