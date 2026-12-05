package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/httpapi"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// fixture is the API over the seeded marketplaces, one host per marketplace.
type fixture struct {
	d       *testpg.DB
	tenants []seed.Tenant
	config  httpapi.Config
	handler http.Handler
}

func serve(t *testing.T) fixture {
	t.Helper()
	d := testpg.Get(t)
	f := fixture{d: d, tenants: d.Seeded(t)}
	hosts := map[string]platform.TenantID{}
	for _, tn := range f.tenants {
		hosts[tn.Slug+".test"] = tn.ID
	}
	f.config = httpapi.Config{App: app.New(d.Platform(t, platform.RoleApp)),
		Tenant: httpapi.Hosts(hosts), Timeout: 30 * time.Second}
	f.handler = httpapi.New(f.config)
	return f
}

// get requests path on the host and decodes the JSON body.
func get(t *testing.T, h http.Handler, host, path string) (int, map[string]any) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "http://"+host+path, nil))
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s: %d %q: %v", path, w.Code, w.Body, err)
	}
	if got := w.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("%s: content type %q", path, got)
	}
	return w.Code, body
}

func items(v any) []map[string]any {
	var out []map[string]any
	for _, e := range v.([]any) {
		out = append(out, e.(map[string]any))
	}
	return out
}

// onlyPublicIDs fails on any identifier of the body that is not a public id.
func onlyPublicIDs(t *testing.T, at string, v any) (ids int) {
	t.Helper()
	switch v := v.(type) {
	case map[string]any:
		for k, e := range v {
			if k == "id" || strings.HasSuffix(k, "_id") {
				s, _ := e.(string)
				if _, err := platform.ParsePublicID(s); err != nil {
					t.Errorf("%s.%s = %v is not a public id", at, k, e)
				}
				ids++
			}
			ids += onlyPublicIDs(t, at+"."+k, e)
		}
	case []any:
		for _, e := range v {
			ids += onlyPublicIDs(t, at, e)
		}
	}
	return ids
}

// A shopper's journey: the whole marketplace, into a category, filtered and sorted, page by page,
// then a product of the results; the two endpoints tell the same story, in public ids only.
func TestSearchThenProductPage(t *testing.T) {
	t.Parallel()
	f := serve(t)
	host := f.tenants[0].Slug + ".test"

	code, home := get(t, f.handler, strings.ToUpper(host)+":8080", "/v1/search?limit=1")
	if code != http.StatusOK || home["marketplace"].(map[string]any)["slug"] != f.tenants[0].Slug ||
		len(items(home["subcategories"])) != 4 || len(items(home["breadcrumb"])) != 0 {
		t.Fatalf("home: %d %v", code, home)
	}
	var electronics string
	for _, c := range items(home["subcategories"]) {
		if c["slug"] == "electronics" {
			electronics = c["id"].(string)
		}
	}

	query := url.Values{"category": {electronics}, "sort": {"price_asc"}, "limit": {"7"},
		"opt.os": {"ios", "android"}, "range.storage_gb": {"1.."}, "min_price": {"1"},
		"max_price": {"100000000"}}
	var results []map[string]any
	var total float64
	for pages := 0; ; pages++ {
		code, page := get(t, f.handler, host, "/v1/search?"+query.Encode())
		if code != http.StatusOK || pages > 30 {
			t.Fatalf("page %d: %d %v", pages, code, page)
		}
		if onlyPublicIDs(t, "search", page) < 10 || len(items(page["breadcrumb"])) != 1 {
			t.Fatalf("page %d: %v", pages, page)
		}
		total = page["total"].(float64)
		results = append(results, items(page["results"])...)
		next, more := page["next"].(string)
		if !more {
			facets := page["facets"].(map[string]any)
			attributes := items(facets["attributes"])
			if attributes[0]["key"] != "os" || attributes[1]["key"] != "storage_gb" ||
				attributes[1]["min"] == nil || len(items(attributes[0]["values"])) != 2 {
				t.Fatalf("attribute facets: %v", attributes)
			}
			break
		}
		query.Set("cursor", next)
	}
	if len(results) != int(total) || total < 8 {
		t.Fatalf("paged %d results of %v", len(results), total)
	}

	first := results[0]
	code, page := get(t, f.handler, host, "/v1/products/"+first["id"].(string))
	if code != http.StatusOK {
		t.Fatalf("product page: %d %v", code, page)
	}
	if onlyPublicIDs(t, "product", page) < 5 {
		t.Fatalf("too few ids: %v", page)
	}
	offers := items(page["offers"])
	if page["title"] != first["title"] || offers[0]["price_minor"] != first["price_minor"] ||
		float64(len(offers)) < first["offers"].(float64) || len(items(page["variants"])) == 0 ||
		len(items(page["images"])) == 0 || len(items(page["attributes"])) == 0 ||
		items(page["breadcrumb"])[0]["slug"] != "electronics" {
		t.Fatalf("the product page disagrees with the result %v:\n%v", first, page)
	}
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

// What a client gets wrong is refused with 400, what the marketplace does not have with 404, and
// another marketplace's ids are not had.
func TestRefusals(t *testing.T) {
	t.Parallel()
	f := serve(t)
	mine, theirs := f.tenants[0], f.tenants[1]
	host := mine.Slug + ".test"
	foreignCategory := f.d.PublicID(t, "catalog.categories", theirs.Categories["electronics"])
	foreignProduct := f.d.PublicID(t, "catalog.products",
		theirs.Products[theirs.ByCategory["laptops"][0]])
	nobody := "01900000-0000-7000-8000-000000000000"
	long := strings.Repeat("a", 101)
	for path, want := range map[string]int{
		"/v1/search":                                                 200,
		"/v1/search?q=ultra&sort=relevance":                          200,
		"/v1/search?flag.wireless=true&brand=a&brand=b":              200,
		"/v1/search?range.screen_in=13..15.6":                        200,
		"/v1/search?color=red":                                       400,
		"/v1/search?q=a&q=b":                                         400,
		"/v1/search?q=%zz":                                           400,
		"/v1/search?q=%00":                                           400,
		"/v1/search?q=" + long:                                       400,
		"/v1/search?q=" + strings.Repeat("a", 9000):                  400,
		"/v1/search?category=7":                                      400,
		"/v1/search?brand=Not%20A%20Slug":                            400,
		"/v1/search?brand=a&brand=b&brand=c&brand=d&brand=e&brand=f": 400,
		"/v1/search?limit=0":                                         400,
		"/v1/search?limit=51":                                        400,
		"/v1/search?limit=ten":                                       400,
		"/v1/search?sort=":                                           400,
		"/v1/search?sort=random":                                     400,
		"/v1/search?sort=relevance":                                  400,
		"/v1/search?cursor=nonsense":                                 400,
		"/v1/search?min_price=-1":                                    400,
		"/v1/search?min_price=2&max_price=1":                         400,
		"/v1/search?max_price=1.5":                                   400,
		"/v1/search?opt.=x":                                          400,
		"/v1/search?opt.Bad=x":                                       400,
		"/v1/search?flag.wireless=yes":                               400,
		"/v1/search?range.screen_in=13":                              400,
		"/v1/search?range.screen_in=..":                              400,
		"/v1/search?range.screen_in=x..":                             400,
		"/v1/search?range.screen_in=NaN..":                           400,
		"/v1/search?range.screen_in=2..1":                            400,
		"/v1/search?flag.a=true&opt.a=x":                             400,
		"/v1/search?category=" + nobody:                              404,
		"/v1/search?category=" + foreignCategory.String():            404,
		"/v1/products/" + nobody:                                     404,
		"/v1/products/" + foreignProduct.String():                    404,
		"/v1/products/1":                                             400,
		"/v1/products/" + nobody + "?x=1":                            400,
	} {
		code, body := get(t, f.handler, host, path)
		if code != want || want != 200 && body["error"] == "" {
			t.Errorf("%s: %d %v, want %d", path, code, body["error"], want)
		}
	}
	// The same ids are found on their own marketplace's host, and no other host is served.
	for host, want := range map[string]int{theirs.Slug + ".test": 200, "elsewhere.test": 404} {
		if code, body := get(t, f.handler, host,
			"/v1/products/"+foreignProduct.String()); code != want {
			t.Errorf("%s: %d %v, want %d", host, code, body["error"], want)
		}
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "http://"+host+"/v1/search", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d", w.Code)
	}
}

// Whatever a client puts in the query, the answer is a result or a refusal, never a failure of the
// server.
func TestNoQueryStringFailsTheServer(t *testing.T) {
	t.Parallel()
	f := serve(t)
	host := f.tenants[0].Slug + ".test"
	names := []string{"q", "category", "brand", "sort", "limit", "cursor", "min_price", "max_price",
		"opt.os", "opt.processor", "flag.wireless", "range.storage_gb", "range.wireless",
		"opt.storage_gb"}
	values := []string{"", "1", "-1", "0", "50", "true", "x86-i7", "..", "1..", "..9e307",
		"9223372036854775807", "-0..0", "newest", "price_desc", "title", "relevance", "a b", "'",
		`"; --`, "\x00", "\xff", "é", "or -", "<->", ":*", "!", "eyJzIjoibmV3ZXN0In0",
		"01900000-0000-7000-8000-000000000000", "1e-400..1e400"}
	r := rand.New(rand.NewPCG(7, 7))
	paths := make(chan string, 200)
	for range cap(paths) {
		q := url.Values{}
		for range r.IntN(3) + 1 {
			q.Add(names[r.IntN(len(names))], values[r.IntN(len(values))])
		}
		paths <- "/v1/search?" + q.Encode()
	}
	close(paths)
	var mu sync.Mutex
	statuses := map[int]int{}
	var clients sync.WaitGroup
	for range 8 {
		clients.Go(func() {
			for path := range paths {
				w := httptest.NewRecorder()
				f.handler.ServeHTTP(w,
					httptest.NewRequest(http.MethodGet, "http://"+host+path, nil))
				if w.Code != 200 && w.Code != 400 && w.Code != 404 {
					t.Errorf("%s: %d %s", path, w.Code, w.Body)
				}
				mu.Lock()
				statuses[w.Code]++
				mu.Unlock()
			}
		})
	}
	clients.Wait()
	if statuses[200] < 10 || statuses[400] < 10 {
		t.Errorf("the generator is lopsided: %v", statuses)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// A request that runs out of time is 503; a failure of the server is 500, logged, and tells the
// client nothing.
func TestFailures(t *testing.T) {
	t.Parallel()
	f := serve(t)
	host := f.tenants[0].Slug + ".test"
	slow := f.config
	slow.Timeout = time.Nanosecond
	if code, body := get(t, httpapi.New(slow), host, "/v1/search"); code != 503 {
		t.Errorf("out of time: %d %v", code, body)
	}

	closed := f.d.Open(t, platform.RoleApp, true)
	closed.Close()
	broken := f.config
	log := new(syncBuffer)
	broken.Log = slog.New(slog.NewTextHandler(log, nil))
	broken.App = app.New(platform.New(closed))
	code, body := get(t, httpapi.New(broken), host, "/v1/search")
	if code != 500 || body["error"] != "internal error" {
		t.Errorf("closed database: %d %v", code, body)
	}
	if !strings.Contains(log.b.String(), "database is closed") {
		t.Errorf("the failure is not logged: %q", log.b.String())
	}

	s := httpapi.NewServer("127.0.0.1:0", f.handler)
	if s.ReadHeaderTimeout <= 0 || s.ReadTimeout <= 0 || s.WriteTimeout <= 0 ||
		s.IdleTimeout <= 0 || s.MaxHeaderBytes <= 0 {
		t.Errorf("an unbounded server: %+v", s)
	}
	defer func() {
		if recover() == nil {
			t.Error("a handler without a timeout was built")
		}
	}()
	httpapi.New(httpapi.Config{App: f.config.App, Tenant: f.config.Tenant})
}
