// Package seed generates a deterministic, realistic marketplace: several tenants, each with the
// category tree, typed attributes, a few hundred products with variants, images and relations,
// sellers and live listings with stock, a little price history, promotions and coupons. The same
// Spec always produces the same data (but for the clock), so tests can assert on it and a demo
// shows the same shop every time.
//
// The seeder is a client of the modules like any other: it queues their typed steps (bulk
// operations by natural key) and runs them with platform.DB, one pipeline per phase. It needs a
// database handle that may provision tenants: connect as platform.RoleOperator.
package seed

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/runtime"
)

// Spec sizes the data. The zero value is not valid: use Small or Demo.
type Spec struct {
	// prefix of the tenant slugs: lets a test seed one more marketplace beside the others
	Namespace         string
	Seed              uint64
	Tenants           int // at most len(tenantNames)
	ProductsPerLeaf   int
	Sellers           int // at most len(sellerNames)
	ListingsPerSeller int
}

// Small is what tests use: two marketplaces, about 150 products each.
func Small() Spec {
	return Spec{Seed: 1, Tenants: 2, ProductsPerLeaf: 7, Sellers: 6, ListingsPerSeller: 30}
}

// Demo is a fuller shop for the demonstration: four marketplaces, about 400 products each.
func Demo() Spec {
	return Spec{Seed: 7, Tenants: 4, ProductsPerLeaf: 20, Sellers: 12, ListingsPerSeller: 80}
}

// Tenant is what was created for one marketplace.
type Tenant struct {
	ID       platform.TenantID
	Slug     string
	Currency string
	// Categories maps slug to id; Products maps slug to id (every product, drafts included).
	Categories map[string]int64
	Products   map[string]int64
	// ByCategory lists the product slugs of each leaf category, in creation order.
	ByCategory map[string][]string
	// Sellers are the ids of the active sellers; Listings the ids of every published listing.
	Sellers  []int64
	Listings []int64
	// Drafts are two products that cannot go live: one lacks a required attribute, one has no
	// variant.
	DraftMissingAttribute, DraftNoVariant int64
	// SKUs lists the variants of the active products.
	SKUs []string
	// Coupons are the codes of the coupons: one of unlimited redemptions, one that runs out after
	// five.
	Coupons []string
}

// Run seeds spec.Tenants marketplaces.
func Run(ctx context.Context, db *platform.DB, spec Spec) ([]Tenant, error) {
	var out []Tenant
	for i := 0; i < spec.Tenants; i++ {
		t, err := seedTenant(ctx, db, spec, i)
		if err != nil {
			return nil, fmt.Errorf("seed: tenant %s: %w", tenantNames[i].slug, err)
		}
		out = append(out, t)
	}
	return out, nil
}

func seedTenant(ctx context.Context, db *platform.DB, spec Spec, index int) (Tenant, error) {
	def := tenantNames[index]
	r := rand.New(rand.NewPCG(spec.Seed, uint64(index)))

	var id *runtime.RowFuture[int64]
	if err := db.Control(ctx, func(p *runtime.Pipeline) error {
		id = tenants.Provision(p).CreateTenant(spec.Namespace+def.slug, def.name,
			def.currency).AssertFound()
		return nil
	}); err != nil {
		return Tenant{}, err
	}
	tid, err := id.Get()
	if err != nil {
		return Tenant{}, err
	}
	t := Tenant{ID: platform.TenantID(tid), Slug: spec.Namespace + def.slug, Currency: def.currency,
		Products: map[string]int64{}}
	cat := buildCatalog(r, def.slug, spec.ProductsPerLeaf)

	// Phase 1: reference data, the whole catalog and its relations: one pipeline, one transaction.
	var products *runtime.SliceFuture[catalog.ProductRef]
	if err := db.Write(ctx, t.ID, func(p *runtime.Pipeline) error {
		people, cats := tenants.In(p, t.ID), catalog.In(p, t.ID)

		people.CreateRole("seller_admin", "Seller administrator").AssertFound()
		people.CreateRole("seller_staff", "Seller staff").AssertFound()
		people.GrantPermissions([]tenants.RoleGrant{
			{RoleKey: "seller_admin", Permission: "listings.manage"}, {RoleKey: "seller_admin",
				Permission: "orders.view"},
			{RoleKey: "seller_admin", Permission: "members.manage"}, {RoleKey: "seller_staff",
				Permission: "orders.view"},
		}).AssertRows(4)
		people.PutSetting("listing.moderation", json.RawMessage(
			`{"mode":"post","max_images":8}`)).AssertRows(1)
		people.PutSetting("checkout.max_items", json.RawMessage(`50`)).AssertRows(1)

		cats.UpsertBrands(cat.brands).AssertRows(int64(len(cat.brands)))
		for _, level := range cat.categoryLevels {
			cats.UpsertCategories(level).AssertRows(int64(len(level)))
		}
		cats.UpsertAttributeDefinitions(cat.definitions).AssertRows(int64(len(cat.definitions)))
		cats.UpsertAttributeOptions(cat.options).AssertRows(int64(len(cat.options)))
		products = cats.ImportProducts(cat.products).AssertRows(int64(len(cat.products)))
		cats.ImportVariants(cat.variants).AssertRows(int64(len(cat.variants)))
		cats.ImportImages(cat.images).AssertRows(int64(len(cat.images)))
		cats.SetAttributes(cat.values).AssertRows(int64(len(cat.values)))
		cats.ImportRelations(cat.relations).AssertRows(int64(len(cat.relations)))
		return nil
	}); err != nil {
		return Tenant{}, err
	}
	refs, err := products.Get()
	if err != nil {
		return Tenant{}, err
	}
	var live []int64
	for _, ref := range refs {
		t.Products[ref.Slug] = ref.ID
		if !cat.drafts[ref.Slug] {
			live = append(live, ref.ID)
		}
	}
	t.ByCategory = cat.bySlug
	t.DraftMissingAttribute, t.DraftNoVariant = t.Products[draftMissingAttribute],
		t.Products[draftNoVariant]

	// Phase 2: go live, and read back the category ids, in one more pipeline.
	slugs := make([]string, 0, len(categories))
	for _, c := range categories {
		slugs = append(slugs, c.slug)
	}
	byslug := map[string]*runtime.RowFuture[catalog.Category]{}
	if err := db.Write(ctx, t.ID, func(p *runtime.Pipeline) error {
		cats := catalog.In(p, t.ID)
		cats.ActivateProducts(live).AssertRows(int64(len(live))).Label("activate products")
		for _, s := range slugs {
			byslug[s] = cats.CategoryBySlug(s).AssertFound()
		}
		return nil
	}); err != nil {
		return Tenant{}, err
	}
	t.Categories = map[string]int64{}
	for s, f := range byslug {
		c, err := f.Get()
		if err != nil {
			return Tenant{}, err
		}
		t.Categories[s] = c.ID
	}
	for _, v := range cat.variants {
		if !cat.drafts[v.ProductSlug] {
			t.SKUs = append(t.SKUs, v.SKU)
		}
	}

	// Phase 3: sellers, onboarded through the application use case, each with its listings.
	application := app.New(db)
	for s := 0; s < spec.Sellers; s++ {
		n := sellerNames[s]
		slug := fmt.Sprintf("seller-%02d", s+1)
		onboarded, err := application.OnboardSeller(ctx, t.ID, app.SellerApplication{
			Slug: slug, LegalName: n.legal, GivenName: n.given, FamilyName: n.family,
			TaxID: taxID(n.legal, s), ExternalRef: slug,
			Location: app.Location{Country: "DE", Region: "BE", City: "Berlin",
				PostalCode: fmt.Sprintf("10%03d", 100+s), AddressLine: fmt.Sprintf(
					"%d Hauptstrasse", 10+s)},
		})
		if err != nil {
			return Tenant{}, err
		}
		t.Sellers = append(t.Sellers, onboarded.SellerID)

		var listed *runtime.SliceFuture[sellers.ListingRef]
		inputs := listingsFor(r, cat, spec.ListingsPerSeller, s)
		if err := db.Write(ctx, t.ID, func(p *runtime.Pipeline) error {
			listed = sellers.In(p, t.ID).ImportListings(onboarded.SellerID, inputs).AssertRows(
				int64(len(inputs)))
			return nil
		}); err != nil {
			return Tenant{}, err
		}
		rows, err := listed.Get()
		if err != nil {
			return Tenant{}, err
		}
		ids := make([]int64, len(rows))
		for i, row := range rows {
			ids[i] = row.ID
		}
		if err := application.PublishListings(ctx, t.ID, ids, nil); err != nil {
			return Tenant{}, err
		}
		t.Listings = append(t.Listings, ids...)
	}

	// Phase 4: stock for every listing, a little price history, promotions and coupons.
	if err := seedCommerce(ctx, db, r, &t); err != nil {
		return Tenant{}, err
	}
	return t, nil
}

// seedCommerce stocks every listing (a few with a backorder limit), gives every seventh listing
// a price history that ends at its asking price, and creates two promotions that apply by
// themselves and two with a coupon each.
func seedCommerce(ctx context.Context, db *platform.DB, r *rand.Rand, t *Tenant) error {
	listings := make([]*runtime.RowFuture[sellers.Listing], len(t.Listings))
	if err := db.Read(ctx, t.ID, func(p *runtime.Pipeline) error {
		for i, id := range t.Listings {
			listings[i] = sellers.In(p, t.ID).Listing(id).AssertFound()
		}
		return nil
	}); err != nil {
		return err
	}
	var lines []inventory.Line
	var prices []int64
	var asking []sellers.Listing
	for _, f := range listings {
		l, err := f.Get()
		if err != nil {
			return err
		}
		lines = append(lines, inventory.Line{Variant: l.VariantID, Seller: l.SellerID,
			Quantity: int64(3 + r.IntN(40))})
		asking = append(asking, l)
		prices = append(prices, l.PriceMinor)
	}
	now := time.Now()
	day := 24 * time.Hour
	return db.Write(ctx, t.ID, func(p *runtime.Pipeline) error {
		stock, price := inventory.In(p, t.ID), pricing.In(p, t.ID)
		for len(lines) > 0 {
			chunk := lines[:min(len(lines), inventory.MaxLines)]
			lines = lines[len(chunk):]
			in, err := inventory.NewLines(chunk...)
			if err != nil {
				return err
			}
			if _, err := stock.Receive(in, "seed"); err != nil {
				return err
			}
		}
		for i, l := range asking {
			if i%10 == 0 {
				if _, err := stock.SetBackorderLimit(l.VariantID, l.SellerID, 5); err != nil {
					return err
				}
			}
			if i%7 != 0 {
				continue
			}
			// two earlier prices, then the asking price
			for _, step := range []struct {
				percent int64
				ago     time.Duration
			}{{120, 90 * day}, {110, 45 * day}, {100, 10 * day}} {
				price.SetPrice(runtime.Val(l.ID), prices[i]*step.percent/100, now.Add(-step.ago))
			}
		}
		return seedPromotions(p, t, now)
	})
}

// seedPromotions: a marketplace-wide 5% and a fixed amount off one seller's listings, both applying
// by themselves; and two coupons, WELCOME10 (10%, unlimited, once per party) and FLASH20 (20%, five
// redemptions in all).
func seedPromotions(p *runtime.Pipeline, t *Tenant, now time.Time) error {
	day := 24 * time.Hour
	price := pricing.In(p, t.ID)
	window := func(from, to time.Duration) (pricing.Window, error) {
		var end *time.Time
		if to != 0 {
			e := now.Add(to)
			end = &e
		}
		return pricing.NewWindow(now.Add(from), end)
	}
	type promotion struct {
		name        string
		percent     int32
		amount      int64
		seller      *int64
		from, to    time.Duration
		coupon      string
		maxRedeemed *int64
	}
	for _, c := range []promotion{
		{"Spring sale", 500, 0, nil, -30 * day, 60 * day, "", nil},
		{"Seller launch offer", 0, 200, &t.Sellers[0], -1 * day, 0, "", nil},
		{"Welcome", 1000, 0, nil, -30 * day, 0, "WELCOME10", nil},
		{"Flash sale", 2000, 0, nil, -1 * day, 7 * day, "FLASH20", i64(5)},
	} {
		discount, err := pricing.Percent(c.percent)
		if c.percent == 0 {
			discount, err = pricing.Fixed(c.amount)
		}
		if err != nil {
			return err
		}
		w, err := window(c.from, c.to)
		if err != nil {
			return err
		}
		spec, err := pricing.NewPromotion(c.name, discount, w, c.seller, c.coupon != "")
		if err != nil {
			return err
		}
		created := price.CreatePromotion(spec).AssertFound()
		if c.coupon == "" {
			continue
		}
		code, err := pricing.ParseCouponCode(c.coupon)
		if err != nil {
			return err
		}
		coupon, err := pricing.NewCoupon(code, c.maxRedeemed, 1)
		if err != nil {
			return err
		}
		price.CreateCoupon(created.Arg(), coupon).AssertFound()
		t.Coupons = append(t.Coupons, c.coupon)
	}
	return nil
}

func taxID(legal string, i int) string {
	if legal == "" {
		return ""
	}
	return fmt.Sprintf("DE%09d", 123456789+i*1117)
}

// catalogData is one tenant's catalog, as the modules' bulk inputs.
type catalogData struct {
	brands         []catalog.BrandInput
	categoryLevels [][]catalog.CategoryInput
	definitions    []catalog.AttributeDefinitionInput
	options        []catalog.AttributeOptionInput
	products       []catalog.ProductInput
	variants       []catalog.VariantInput
	images         []catalog.ImageInput
	values         []catalog.AttributeValueInput
	relations      []catalog.RelationInput
	drafts         map[string]bool
	bySlug         map[string][]string // leaf category -> product slugs
	basePrice      map[string]int64    // product slug -> typical price
}

const (
	draftMissingAttribute = "draft-laptop-missing-memory"
	draftNoVariant        = "draft-book-without-variant"
)

func slugify(s string) string {
	var b strings.Builder
	dash := true
	for _, c := range strings.ToLower(s) {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			b.WriteRune(c)
			dash = false
		} else if !dash {
			b.WriteByte('-')
			dash = true
		}
	}
	return strings.TrimSuffix(b.String(), "-")
}

func skuPart(s string) string { return strings.ToUpper(strings.ReplaceAll(slugify(s), "-", "")) }

func pick[T any](r *rand.Rand, xs []T) T { return xs[r.IntN(len(xs))] }

func str(s string) *string { return &s }
func i64(n int64) *int64   { return &n }
func boolean(b bool) *bool { return &b }
