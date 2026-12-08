package app_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/audit"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

var ctx = context.Background()

func ptr[T any](v T) *T { return &v }

// turnsOf is the number of network round trips fn costs on warm connections and statement shapes:
// it runs fn once to warm up (shapes that forward values are described by the server the first
// time) and measures the second.
func turnsOf(t *testing.T, turns *testpg.Turns, fn func(attempt int)) int64 {
	t.Helper()
	fn(0)
	before := turns.Count()
	fn(1)
	return turns.Count() - before
}

func application(t *testing.T) (a *app.App, db *platform.DB, turns *testpg.Turns) {
	t.Helper()
	db, turns = testpg.Get(t).PlatformCounting(t, platform.RoleApp)
	return app.New(db), db, turns
}

func newSeller(t *testing.T, a *app.App, tenant platform.TenantID, n string) app.OnboardedSeller {
	t.Helper()
	s, err := a.OnboardSeller(ctx, tenant, app.SellerApplication{
		Slug: "shop-" + n, LegalName: "Shop " + n + " Ltd", ExternalRef: "ref-" + n,
		Location: app.Location{Country: "NL", City: "Utrecht", PostalCode: "3511",
			AddressLine: "1 Oudegracht"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// sellerState summarises what onboarding left behind, so that two runs on different paths can be
// compared.
func sellerState(t *testing.T, db *platform.DB, tenant platform.TenantID, seller int64) string {
	t.Helper()
	var s *sqlgen.RowFuture[sellers.Seller]
	var h *sqlgen.SliceFuture[audit.Entry]
	if err := db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		s, h = sellers.In(p, tenant).Seller(seller), audit.In(p, tenant).History("seller", seller,
			10)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	row, err := s.Get()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := h.Get()
	if err != nil {
		t.Fatal(err)
	}
	var actions []string
	for _, e := range entries {
		actions = append(actions, e.Action)
	}
	return fmt.Sprintf("%s %s %s %s %v", row.Status, row.PartyKind, row.DisplayName, *row.City,
		actions)
}

// Onboarding a seller touches three modules (tenants, sellers, audit) and forwards the party id and
// the seller id between them. It is one transaction and one network round trip, gives the same
// result on the sequential path, and rolls back as a whole when a step fails.
func TestOnboardSellerIsOneAtomicRoundTrip(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, turns := application(t)
	tenant := d.NewTenant(t)

	var last app.OnboardedSeller
	got := turnsOf(t, turns, func(i int) { last = newSeller(t, a, tenant, fmt.Sprint(i)) })
	if got != 1 {
		t.Errorf("onboarding took %d round trips, want 1", got)
	}
	wire := sellerState(t, db, tenant, last.SellerID)

	seqDB := d.PlatformSequential(t, platform.RoleApp)
	seqTenant := d.NewTenant(t)
	seq := newSeller(t, app.New(seqDB), seqTenant, "1")
	if want := sellerState(t, seqDB, seqTenant, seq.SellerID); want != wire {
		t.Errorf("the sequential path left\n%s\nthe wire path left\n%s", want, wire)
	}
	if wire != "active organization Shop 1 Ltd Utrecht [seller.onboarded]" {
		t.Errorf("state = %s", wire)
	}

	t.Run("a failing step rolls everything back", func(t *testing.T) {
		_, err := a.OnboardSeller(ctx, tenant, app.SellerApplication{
			Slug: "bad", LegalName: "Bad Ltd", ExternalRef: "ref-bad", Location: app.Location{
				Country: "Netherlands", City: "x", PostalCode: "1", AddressLine: "y"},
		})
		if platform.Constraint(err) != "fulfillment_locations_country_check" {
			t.Fatalf("err = %v", err)
		}
		var n int
		d.Open(t, platform.RoleOperator, false).QueryRow(
			`SELECT count(*) FROM tenants.parties WHERE tenant_id = $1
				AND external_ref = 'ref-bad'`, int64(tenant)).Scan(&n)
		if n != 0 {
			t.Fatalf("%d parties of the rolled back onboarding remain", n)
		}
	})
	t.Run("a seller without a location cannot be activated", func(t *testing.T) {
		// The guard of ActivateSeller, not a constraint of an earlier step: the party and the
		// seller are created, the location is not, and the activation's row-count assertion aborts
		// all of it.
		err := db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
			people, sel := tenants.In(p, tenant), sellers.In(p, tenant)
			party := people.RegisterPerson("No", "Where", ptr("ref-nowhere"))
			seller := sel.OpenSeller(party.Arg(), "nowhere").AssertFound()
			sel.Activate(seller.Arg()).AssertRows(1).Label("activate seller")
			return nil
		})
		var ae *sqlgen.AssertionError
		if !errors.As(err, &ae) || ae.Label != "activate seller" || ae.Got != 0 {
			t.Fatalf("err = %v, want the activation assertion", err)
		}
		var n int
		d.Open(t, platform.RoleOperator, false).QueryRow(
			`SELECT count(*) FROM sellers.sellers WHERE tenant_id = $1 AND slug = 'nowhere'`,
			int64(tenant)).Scan(&n)
		if n != 0 {
			t.Fatalf("the rolled back seller exists")
		}
	})
	if s := db.Stats(); s.SequentialPipelines != 0 {
		t.Errorf("a pipeline fell back to the sequential path: %+v", s.FallbackReasons)
	}
}

// listing imports a draft listing of the seller for the n-th SKU of the dataset; it returns its id
// and the id of the catalog product it offers.
func listing(t *testing.T, d *testpg.DB, db *platform.DB, tenant platform.TenantID, seller int64,
	sku string, price int64) (id, product int64) {
	t.Helper()
	var f *sqlgen.SliceFuture[sellers.ListingRef]
	if err := db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		f = sellers.In(p, tenant).ImportListings(seller, []sellers.ListingInput{
			{VariantSKU: sku, SellerSKU: "L-" + sku, Condition: sellers.ConditionNew,
				PriceMinor: price}}, pricing.FollowAskingPrices).AssertRows(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := f.Get()
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Open(t, platform.RoleOperator, false).QueryRow(
		`SELECT product_id FROM catalog.variants WHERE tenant_id = $1 AND sku = $2`, int64(tenant),
		sku).Scan(&product); err != nil {
		t.Fatal(err)
	}
	return rows[0].ID, product
}

// Publishing is a data-dependent transaction over sellers, catalog (through the variant card the
// update is guarded by) and audit: the audit entry is written only when the listing went live;
// otherwise the reasons are read, in the same round trip, and nothing is written.
func TestPublishListing(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, turns := application(t)
	tn := d.SeedOne(t)

	scenario := func(t *testing.T, a *app.App, db *platform.DB, tn seed.Tenant) map[string]string {
		t.Helper()
		live, dark := newSeller(t, a, tn.ID, "live"), newSeller(t, a, tn.ID, "dark")
		okListing, _ := listing(t, d, db, tn.ID, live.SellerID, tn.SKUs[0], 1999)
		retiredListing, retiredProduct := listing(t, d, db, tn.ID, live.SellerID,
			tn.SKUs[len(tn.SKUs)-1], 2999)
		darkListing, _ := listing(t, d, db, tn.ID, dark.SellerID, tn.SKUs[1], 3999)
		if _, err := a.SuspendSeller(ctx, tn.ID, dark.SellerID, "under review", nil); err != nil {
			t.Fatal(err)
		}
		if err := db.Write(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
			catalog.In(p, tn.ID).Retire(retiredProduct).AssertRows(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		out := map[string]string{}
		for _, c := range []struct {
			name string
			id   int64
		}{{"ok", okListing}, {"again", okListing}, {"retired product", retiredListing}, {
			"suspended seller", darkListing}} {
			name := c.name
			r, err := a.PublishListing(ctx, tn.ID, c.id, nil)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			var why []string
			for _, b := range r.Blockers {
				why = append(why, b.Reason+"="+b.Detail)
			}
			out[name] = fmt.Sprint(r.Published, why)
		}
		var h *sqlgen.SliceFuture[audit.Entry]
		db.Read(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
			h = audit.In(p, tn.ID).History("listing", okListing, 10)
			return nil
		})
		es, _ := h.Get()
		out["audit"] = fmt.Sprint(len(es))
		return out
	}

	wire := scenario(t, a, db, tn)
	want := map[string]string{
		"ok": "true []", "again": "false [state=published]", "audit": "1",
		"retired product":  "false [product=the catalog does not offer this variant]",
		"suspended seller": "false [seller=suspended]",
	}
	if !reflect.DeepEqual(wire, want) {
		t.Errorf("outcomes = %v, want %v", wire, want)
	}

	seqDB := d.PlatformSequential(t, platform.RoleApp)
	if got := scenario(t, app.New(seqDB), seqDB, d.SeedOne(t)); !reflect.DeepEqual(got, want) {
		t.Errorf("the sequential path gives %v", got)
	}

	// One round trip whichever branch is taken.
	s := newSeller(t, a, tn.ID, "turns")
	var ids []int64
	for i := 0; i < 2; i++ {
		id, _ := listing(t, d, db, tn.ID, s.SellerID, tn.SKUs[10+i], 500)
		ids = append(ids, id)
	}
	for _, c := range []struct {
		name string
		pick func(i int) int64
	}{
		{"published", func(i int) int64 { return ids[i] }}, // each run publishes a draft
		// already live: the reasons are read instead
		{"blocked", func(int) int64 { return ids[0] }},
	} {
		if got := turnsOf(t, turns, func(i int) {
			if _, err := a.PublishListing(ctx, tn.ID, c.pick(i), nil); err != nil {
				t.Fatal(err)
			}
		}); got != 1 {
			t.Errorf("publish (%s) took %d round trips, want 1", c.name, got)
		}
	}
	if st := db.Stats(); st.SequentialPipelines != 0 {
		t.Errorf("sequential pipelines: %+v", st.FallbackReasons)
	}
}

// Suspending a seller is one transaction over sellers and audit: the seller, its listings and the
// audit entry change together; nothing of the seller is on sale; it comes back when
// reinstated and republished.
func TestSuspendSeller(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, turns := application(t)
	tn := d.SeedOne(t)
	seller := tn.Sellers[0]

	// What is on sale is read as a shopper reads it: the offers on the page of a product the seller
	// lists.
	var product, sellerPublic platform.PublicID
	op := d.Open(t, platform.RoleOperator, false)
	if err := op.QueryRow(`SELECT p.public_id, s.public_id
		FROM sellers.listings l
		JOIN sellers.sellers s ON s.tenant_id = l.tenant_id AND s.id = l.seller_id
		JOIN catalog.variants v ON v.tenant_id = l.tenant_id AND v.id = l.variant_id
		JOIN catalog.products p ON p.tenant_id = v.tenant_id AND p.id = v.product_id
		WHERE l.tenant_id = $1 AND l.seller_id = $2 AND l.state = 'published'
		AND p.status = 'active'
		ORDER BY l.id LIMIT 1`, int64(tn.ID), seller).Scan(&product, &sellerPublic); err != nil {
		t.Fatal(err)
	}
	onSale := func() (n int) {
		page, err := a.ProductPage(ctx, tn.ID, product)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range page.Offers {
			if o.SellerPublicID == sellerPublic {
				n++
			}
		}
		return n
	}
	var published int64
	if err := op.QueryRow(`SELECT count(*) FROM sellers.listings WHERE tenant_id = $1
		AND seller_id = $2 AND state = 'published'`, int64(tn.ID), seller).Scan(
		&published); err != nil {
		t.Fatal(err)
	}
	before := onSale()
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
	if paused != published || onSale() != 0 {
		t.Fatalf("paused %d of %d listings, %d still on sale", paused, published,
			onSale())
	}

	// A second suspension finds the seller already suspended and writes nothing.
	_, err := a.SuspendSeller(ctx, tn.ID, seller, "again", nil)
	var ae *sqlgen.AssertionError
	if !errors.As(err, &ae) || ae.Label != "suspend seller" {
		t.Fatalf("suspending twice: %v", err)
	}

	// Reinstated, its listings come back once published again.
	var ids []int64
	r, _ := op.Query(
		`SELECT id FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
			AND state = 'paused'`, int64(tn.ID), seller)
	for r.Next() {
		var id int64
		r.Scan(&id)
		ids = append(ids, id)
	}
	r.Close()
	if err := db.Write(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
		s := sellers.In(p, tn.ID)
		s.Activate(sqlgen.Val(seller)).AssertRows(1)
		s.Publish(ids).AssertRows(int64(len(ids)))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if after := onSale(); after != before {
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
	var ae *sqlgen.AssertionError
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

// Whatever writes a listing's asking price (its import, a re-import, a change), what a quote says
// of an instant that has passed stays so: the history begins with the import (before it the
// listing had no price, and a quote has no row), and each later write begins a period where it was
// made. Every listing of a seeded marketplace has its asking price in force.
func TestAskingPriceWritesLeaveThePastAlone(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, db, _ := application(t)
	tn := d.SeedOne(t)
	op := d.Open(t, platform.RoleOperator, false)
	var unpriced int
	if err := op.QueryRow(`SELECT count(*) FROM sellers.listings l WHERE l.tenant_id = $1
		AND NOT EXISTS (SELECT 1 FROM pricing.listing_prices p WHERE p.tenant_id = l.tenant_id
			AND p.listing_id = l.id AND upper_inf(p.period) AND p.price_minor = l.price_minor)`,
		int64(tn.ID)).Scan(&unpriced); err != nil || unpriced != 0 {
		t.Fatalf("%d seeded listings without their asking price in force: %v", unpriced, err)
	}
	clock := func() (now time.Time) {
		t.Helper()
		if err := op.QueryRow(`SELECT clock_timestamp()`).Scan(&now); err != nil {
			t.Fatal(err)
		}
		return now
	}
	s := newSeller(t, a, tn.ID, "history")
	var instants []time.Time // after each write, the first before any
	var prices []int64       // in force at each of them, 0 for none
	write := func(price int64, fn func()) {
		instants, prices = append(instants, clock()), append(prices, price)
		fn()
	}
	var id int64
	write(0, func() {
		id, _ = listing(t, d, db, tn.ID, s.SellerID, tn.SKUs[2], 1000)
		if err := a.PublishListings(ctx, tn.ID, []int64{id}, nil); err != nil {
			t.Fatal(err)
		}
	})
	write(1000, func() { listing(t, d, db, tn.ID, s.SellerID, tn.SKUs[2], 1500) }) // a re-import
	write(1500, func() {
		if err := a.ChangePrice(ctx, tn.ID, id, 2000, nil); err != nil {
			t.Fatal(err)
		}
	})
	instants, prices = append(instants, clock()), append(prices, 2000)
	for i, at := range instants {
		var f *sqlgen.SliceFuture[pricing.Quoted]
		if err := db.Read(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
			var err error
			f, err = pricing.In(p, tn.ID).Quote(pricing.At(at), []int64{id})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		rows, err := f.Get()
		if err != nil {
			t.Fatal(err)
		}
		if prices[i] == 0 && len(rows) != 0 ||
			prices[i] != 0 && (len(rows) != 1 || rows[0].PriceMinor != prices[i]) {
			t.Errorf("at %v, after %d writes: %+v, want a price of %d", at, i, rows, prices[i])
		}
	}
}

// A price change is one transaction over sellers (the asking price search shows), pricing (the
// history a quote reads) and audit: all three change or none does, and a retry is harmless (it
// changes nothing and records nothing).
func TestChangePriceKeepsTheAskingPriceAndTheHistoryInStep(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	a, _, _ := application(t)
	tn := d.SeedOne(t)
	op := d.Open(t, platform.RoleOperator, false)
	id := tn.Listings[1]
	state := func() (asking int64, periods, open int, audited int) {
		t.Helper()
		if err := op.QueryRow(`SELECT
			(SELECT price_minor FROM sellers.listings WHERE tenant_id = $1 AND id = $2),
			(SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1 AND listing_id = $2),
			(SELECT count(*) FROM pricing.listing_prices WHERE tenant_id = $1 AND listing_id = $2
				AND upper_inf(period)),
			(SELECT count(*) FROM audit.entries WHERE tenant_id = $1
				AND action = 'listing.price_changed' AND subject_id = $2)`,
			int64(tn.ID), id).Scan(&asking, &periods, &open, &audited); err != nil {
			t.Fatal(err)
		}
		return
	}
	_, before, _, _ := state()
	for _, price := range []int64{4242, 4242, 1717} { // the second is a retry
		if err := a.ChangePrice(ctx, tn.ID, id, price, nil); err != nil {
			t.Fatal(err)
		}
		if asking, _, open, _ := state(); asking != price || open != 1 {
			t.Fatalf("after a change to %d: asking price %d, %d open periods", price, asking, open)
		}
	}
	if asking, periods, _, audited := state(); asking != 1717 || periods != before+2 ||
		audited != 2 {
		t.Fatalf("asking price %d, %d periods (had %d), %d audit entries", asking, periods, before,
			audited)
	}
	for name, c := range map[string]struct {
		listing, price int64
	}{"an unknown listing": {987654321, 5}, "a negative price": {id, -1}} {
		if err := a.ChangePrice(ctx, tn.ID, c.listing, c.price, nil); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if asking, periods, _, audited := state(); asking != 1717 || periods != before+2 ||
		audited != 2 {
		t.Fatalf("refused changes left asking price %d, %d periods, %d audit entries", asking,
			periods, audited)
	}
}

var marketplaces atomic.Int64

// A marketplace and its terms are written together or not at all.
func TestProvisionMarketplaceWritesTheTermsWithTheTenant(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	control, super := app.New(d.Platform(t, platform.RoleOperator)), d.OpenSuperuser(t)
	provision := func(slug string, bps int32) (platform.TenantID, error) {
		return control.ProvisionMarketplace(ctx, app.Marketplace{Slug: slug, Name: "A market",
			Currency: "EUR", CommissionBPS: bps})
	}
	slug := fmt.Sprint("provisioned-", marketplaces.Add(1))
	// stored is the marketplaces of a slug, with the rates of their terms (-1: without).
	stored := func(slug string) (out string) {
		t.Helper()
		if err := super.QueryRow(`SELECT COALESCE(string_agg(
				t.id || ':' || COALESCE(l.commission_bps, -1), ' '), '')
			FROM tenants.tenants t LEFT JOIN ledger.terms l ON l.tenant_id = t.id
			WHERE t.slug = $1`, slug).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	id, err := provision(slug, 250)
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprint(id, ":250")
	if got := stored(slug); got != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
	if _, err := provision(slug, 300); platform.Constraint(err) != "tenants_slug_key" {
		t.Errorf("a slug taken: %v", err)
	}
	if got := stored(slug); got != want {
		t.Errorf("after a slug taken: %q, want %q", got, want)
	}
	for _, bps := range []int32{-1, 10001} {
		refused := fmt.Sprint(slug, "-refused")
		if _, err := provision(refused, bps); platform.Constraint(err) !=
			"terms_commission_bps_check" {
			t.Errorf("%d bps: %v", bps, err)
		}
		if got := stored(refused); got != "" {
			t.Errorf("%d bps left the marketplace %q", bps, got)
		}
	}
}
