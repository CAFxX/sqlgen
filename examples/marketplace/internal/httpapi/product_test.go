package httpapi_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/httpapi"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// shopAPI is the API of a shop built for a test, on shop.test.
func shopAPI(t *testing.T, d *testpg.DB, s *testpg.Shop) httpapi.Config {
	t.Helper()
	return httpapi.Config{App: app.New(d.Platform(t, platform.RoleApp)), Timeout: 30 * time.Second,
		Tenant: httpapi.Hosts(map[string]platform.TenantID{"shop.test": s.Tenant})}
}

// productPage reads the page of a product of the shop.
func productPage(t *testing.T, d *testpg.DB, h http.Handler, product int64) map[string]any {
	t.Helper()
	path := "/v1/products/" + d.PublicID(t, "catalog.products", product).String()
	code, body := get(t, h, "shop.test", path)
	if code != http.StatusOK {
		t.Fatalf("%s: %d %v", path, code, body)
	}
	return body
}

// A bundle lists its components and a book its text attribute: the parts of a product page that
// most products leave empty.
func TestProductPagesOfEveryKind(t *testing.T) {
	t.Parallel()
	f := serve(t)
	tn := f.tenants[0]
	for category, check := range map[string]func(page map[string]any) bool{
		"bundles": func(page map[string]any) bool {
			parts := items(page["components"])
			return len(parts) > 0 && parts[0]["quantity"].(float64) >= 1
		},
		"fiction": func(page map[string]any) bool {
			for _, a := range items(page["attributes"]) {
				if a["key"] == "author" {
					return a["value"] != ""
				}
			}
			return false
		},
	} {
		id := f.d.PublicID(t, "catalog.products", tn.Products[tn.ByCategory[category][1]])
		code, page := get(t, f.handler, tn.Slug+".test", "/v1/products/"+id.String())
		if code != http.StatusOK || !check(page) || onlyPublicIDs(t, category, page) == 0 {
			t.Errorf("%s: %d %v", category, code, page)
		}
	}
}

// A bundle goes on listing what is in it after a content stops being sold on its own, but names
// and links only the contents that have a page.
func TestBundleContentsNoLongerSold(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	db := d.Platform(t, platform.RoleApp)
	h := httpapi.New(httpapi.Config{App: app.New(db), Timeout: 30 * time.Second,
		Tenant: httpapi.Hosts(map[string]platform.TenantID{"shop.test": tn.ID})})
	bundle := d.PublicID(t, "catalog.products", tn.Products[tn.ByCategory["bundles"][0]])
	retired := tn.ByCategory["laptops"][0] // in the first bundle
	contents := func() (all []map[string]any) {
		code, page := get(t, h, "shop.test", "/v1/products/"+bundle.String())
		if code != http.StatusOK {
			t.Fatalf("%d %v", code, page)
		}
		return items(page["components"])
	}
	before := contents()
	if err := db.Write(context.Background(), tn.ID, func(p *runtime.Pipeline) error {
		catalog.In(p, tn.ID).Retire(tn.Products[retired]).AssertRows(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	after, unnamed := contents(), 0
	for i, c := range after {
		if c["id"] == nil && c["slug"] == nil {
			unnamed++
			if before[i]["slug"] != retired || c["title"] != before[i]["title"] ||
				c["quantity"] != before[i]["quantity"] {
				t.Errorf("%v became %v", before[i], c)
			}
		} else if !reflect.DeepEqual(c, before[i]) {
			t.Errorf("%v became %v", before[i], c)
		}
	}
	if len(after) != len(before) || unnamed != 1 {
		t.Errorf("contents %v became %v", before, after)
	}
}

// A product page names only what is or was on sale: a retired content of a bundle keeps its title
// but loses its page, one that was never on sale is only counted, and the related products listed
// are those on sale.
func TestProductPageShowsNothingNeverOnSale(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	h := httpapi.New(shopAPI(t, d, s))
	bundle := s.Product(t, "Bundle", 10)
	onSale := s.Product(t, "On sale", 1)
	draft := func(title string) int64 {
		id := s.Product(t, title, 1)
		s.Exec(t, `UPDATE catalog.products SET status = 'draft' WHERE id = $1`, id)
		return id
	}
	sold, unannounced, dropped := draft("Sold once"), draft("UNANNOUNCED"), draft("DROPPED")
	db := d.Platform(t, platform.RoleApp)
	if err := db.Write(context.Background(), s.Tenant, func(p *runtime.Pipeline) error {
		cat := catalog.In(p, s.Tenant)
		cat.ActivateProducts([]int64{sold})
		cat.Retire(sold).AssertRows(1)
		cat.Retire(dropped).AssertRows(1) // a draft that never went on sale
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for quantity, part := range []int64{onSale, sold, unannounced, dropped} {
		s.Relate(t, part, catalog.PartOfBundle, bundle, int64(quantity+1))
	}
	for _, other := range []int64{onSale, sold, unannounced, dropped} {
		s.Relate(t, other, catalog.AccessoryTo, bundle)
	}

	got := productPage(t, d, h, bundle)
	public := func(id int64) string { return d.PublicID(t, "catalog.products", id).String() }
	want := []map[string]any{
		{"id": public(onSale), "title": "On sale", "quantity": 1.0},
		{"title": "Sold once", "quantity": 2.0},
		// never on sale: anonymous, after the named ones, the smaller quantity first
		{"quantity": 3.0},
		{"quantity": 4.0},
	}
	parts := items(got["components"])
	if len(parts) > 0 && parts[0]["slug"] != nil {
		delete(parts[0], "slug") // the shop's own naming; only its presence matters
	} else {
		t.Errorf("the content on sale has no slug: %v", parts)
	}
	if !reflect.DeepEqual(parts, want) {
		t.Errorf("components %v, want %v", parts, want)
	}
	if related := items(got["related"]); len(related) != 1 || related[0]["id"] != public(onSale) {
		t.Errorf("related %v", related)
	}
	body := fmt.Sprint(got)
	for _, secret := range []string{"UNANNOUNCED", "DROPPED", public(sold), public(unannounced),
		public(dropped)} {
		if strings.Contains(body, secret) {
			t.Errorf("the page shows %q: %s", secret, body)
		}
	}
}

// Bundles nest into graphs with exponentially many paths; their page adds the quantities up level
// by level. Contents past the bounds of that are left out, which the page says and the log tells.
func TestBundleGraphWithManyPaths(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	config, log := shopAPI(t, d, s), new(syncBuffer)
	config.Log = slog.New(slog.NewTextHandler(log, nil))
	config.Timeout = 10 * time.Second
	h := httpapi.New(config)
	const depth = 22
	top := s.Product(t, "Top", 1)
	level := []int64{top}
	for i := range depth {
		below := []int64{s.Product(t, fmt.Sprintf("a%02d", i)),
			s.Product(t, fmt.Sprintf("b%02d", i))}
		for _, whole := range level {
			for _, part := range below {
				s.Relate(t, part, catalog.PartOfBundle, whole, 1)
			}
		}
		level = below
	}
	got := productPage(t, d, h, top)
	parts := items(got["components"])
	if got["components_omitted"] != false || len(parts) != 2 ||
		parts[0]["quantity"] != float64(1<<(depth-1)) || parts[0]["title"] != "a21" ||
		parts[1]["quantity"] != float64(1<<(depth-1)) || log.b.Len() != 0 {
		t.Errorf("contents %v, omitted %v, log %q", parts, got["components_omitted"],
			log.b.String())
	}
	// a bundle that contains itself cannot be listed
	s.Relate(t, top, catalog.PartOfBundle, level[0], 1)
	got = productPage(t, d, h, top)
	if got["components_omitted"] != true || len(items(got["components"])) != 0 ||
		!strings.Contains(log.b.String(), "bundle contents omitted") {
		t.Errorf("a cycle: contents %v, omitted %v, log %q", got["components"],
			got["components_omitted"], log.b.String())
	}
}

// A product page lists the cheapest offers, fifty at most.
func TestProductPageListsTheCheapestOffers(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	var prices []int64
	for p := int64(60); p > 0; p-- {
		prices = append(prices, p)
	}
	offers := items(productPage(t, d, httpapi.New(shopAPI(t, d, s)),
		s.Product(t, "Popular", prices...))["offers"])
	if len(offers) != 50 || offers[0]["price_minor"] != 1.0 || offers[49]["price_minor"] != 50.0 {
		t.Errorf("%d offers: %v", len(offers), offers)
	}
}

// The facets of the filtered attributes lead, in the order of the filters' parameter names:
// whatever order a query gives them in, the same request is made of it.
func TestFiltersApplyInTheOrderOfTheirNames(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	product := s.Product(t, "Everything", 1)
	query := url.Values{}
	// the keys alone would sort the other way, as would the attributes' positions
	for position, filter := range []struct{ kind, key, valueType, asked string }{
		{"flag", "f_one", "boolean", "true"}, {"flag", "e_two", "boolean", "true"},
		{"opt", "d_three", "enum", "x"}, {"opt", "c_four", "enum", "x"},
		{"range", "b_five", "integer", "1.."}, {"range", "a_six", "integer", "1.."},
	} {
		attribute := s.ID(t, `INSERT INTO catalog.attribute_definitions (tenant_id, category_id,
				key, label, value_type, position) VALUES ($1, $2, $3, 'L', $4, $5) RETURNING id`,
			s.Tenant, s.Category, filter.key, filter.valueType, position)
		var flag *bool
		var number, option *int64
		switch filter.valueType {
		case "boolean":
			flag = new(true)
		case "integer":
			number = new(int64(5))
		default:
			option = new(s.ID(t, `INSERT INTO catalog.attribute_options (tenant_id,
				attribute_id, value, label) VALUES ($1, $2, 'x', 'X') RETURNING id`,
				s.Tenant, attribute))
		}
		s.Exec(t, `INSERT INTO catalog.product_attribute_values (tenant_id, product_id,
				attribute_id, value_type, bool_value, int_value, option_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			s.Tenant, product, attribute, filter.valueType, flag, number, option)
		query.Set(filter.kind+"."+filter.key, filter.asked)
	}
	want := []string{"e_two", "f_one", "c_four", "d_three", "a_six", "b_five"}
	h := httpapi.New(shopAPI(t, d, s))
	for range 3 {
		code, body := get(t, h, "shop.test", "/v1/search?"+query.Encode())
		var got []string
		if code == http.StatusOK {
			for _, a := range items(body["facets"].(map[string]any)["attributes"]) {
				got = append(got, a["key"].(string))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%d: facets %v, want %v", code, got, want)
		}
	}
}
