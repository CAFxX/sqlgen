package search_test

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

func request(t testing.TB, p search.Params) search.Request {
	t.Helper()
	r, err := search.NewRequest(p)
	if err != nil {
		t.Fatalf("%+v: %v", p, err)
	}
	return r
}

// run answers the searches on one snapshot, queued on one pipeline.
func run(t testing.TB, db *platform.DB, tenant platform.TenantID,
	requests ...search.Request) []search.Results {
	t.Helper()
	pending := make([]*search.Pending, len(requests))
	if err := db.Read(context.Background(), tenant, func(p *runtime.Pipeline) error {
		for i, r := range requests {
			pending[i] = search.In(p, tenant).Search(r)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	results := make([]search.Results, len(requests))
	for i, s := range pending {
		var err error
		if results[i], err = s.Get(); err != nil {
			t.Fatal(err)
		}
	}
	return results
}

// walk reads every page of the search.
func walk(t testing.TB, db *platform.DB, tenant platform.TenantID,
	p search.Params) (first search.Results, hits []search.Hit) {
	t.Helper()
	for page := 0; ; page++ {
		res := run(t, db, tenant, request(t, p))[0]
		if page == 0 {
			first = res
		}
		if res.Total != first.Total || len(res.Hits) > p.Limit ||
			res.Next != "" && len(res.Hits) != p.Limit {
			t.Fatalf("page %d: %d hits of %d (first page said %d), next %q", page, len(res.Hits),
				res.Total, first.Total, res.Next)
		}
		hits = append(hits, res.Hits...)
		if res.Next == "" {
			return first, hits
		}
		if len(hits) > int(first.Total) {
			t.Fatalf("paged %d hits of %d: the pages do not end", len(hits), first.Total)
		}
		p.Cursor = res.Next
	}
}

func checkHits(t *testing.T, w world, q query, sort search.Sort, got []search.Hit) {
	t.Helper()
	m := w.matches(q, relax{})
	want := ordered(m, sort)
	if len(got) != len(want) {
		t.Fatalf("%d hits, the oracle finds %d", len(got), len(want))
	}
	byID := map[platform.PublicID]*product{}
	for _, p := range want {
		byID[p.public] = p
	}
	for i, h := range got {
		p := byID[h.ProductPublicID]
		if p == nil {
			t.Fatalf("hit %d (%s) does not match, or came twice", i, h.Title)
		}
		delete(byID, h.ProductPublicID)
		if sort == search.Relevance {
			// only the database ranks: ranks fall, and the id (descending) breaks ties
			if i > 0 && cmp.Or(cmp.Compare(h.Rank, got[i-1].Rank),
				slices.Compare(h.ProductPublicID[:], got[i-1].ProductPublicID[:])) >= 0 {
				t.Fatalf("hits %d and %d are out of rank order", i-1, i)
			}
		} else if p != want[i] {
			t.Fatalf("hit %d is %q, want %q", i, h.Title, want[i].title)
		}
		offers := m[p]
		if h.Title != p.title || h.FromPriceMinor != offers[0].price ||
			h.SellerName != offers[0].seller || h.Offers != int64(len(offers)) ||
			!slices.Equal(h.Colors, p.colors) {
			t.Fatalf("hit %d: %+v\nwant %q from %+v of %d offers, colors %v", i, h, p.title,
				offers[0], len(offers), p.colors)
		}
	}
}

// brandsInOrder reports whether the brand facet may list b right after a: the selected brands
// come first, and among those alike in that the larger count before the smaller.
func brandsInOrder(selected []string, a, b catalog.BrandCount) bool {
	if first := slices.Contains(selected, a.Slug); first != slices.Contains(selected, b.Slug) {
		return first
	}
	return a.Products >= b.Products
}

func checkFacets(t *testing.T, db *platform.DB, tenant platform.TenantID, w world, q query,
	res search.Results) {
	t.Helper()
	all := w.matches(q, relax{})
	if res.Total != int64(len(all)) || res.More {
		t.Errorf("total %d (more %v), the oracle counts %d", res.Total, res.More, len(all))
	}

	brands := map[string]int64{}
	for p := range w.matches(q, relax{brands: true}) {
		if p.brand != "" {
			brands[p.brand]++
		}
	}
	for _, selected := range q.brands {
		brands[selected] += 0 // a selected brand is listed, whatever it counts
	}
	gotBrands := map[string]int64{}
	for i, b := range res.Brands {
		gotBrands[b.Slug] = b.Products
		if i > 0 && !brandsInOrder(q.brands, res.Brands[i-1], b) {
			t.Errorf("brands out of order, %v selected: %+v", q.brands, res.Brands)
		}
	}
	if !reflect.DeepEqual(gotBrands, brands) {
		t.Errorf("brand facet %v, want %v", gotBrands, brands)
	}

	var parent int64
	if q.category != nil {
		parent = w.categoryByPublic(*q.category).id
	}
	categories, gotCategories := map[platform.PublicID]int64{}, map[platform.PublicID]int64{}
	for _, c := range w.categories {
		for p := range all {
			if c.parent == parent && w.within(p.category, c.id) {
				categories[c.public]++
			}
		}
	}
	for _, c := range res.Categories {
		gotCategories[c.PublicID] = c.Products
	}
	if !reflect.DeepEqual(gotCategories, categories) {
		t.Errorf("category facet %v, want %v", gotCategories, categories)
	}

	// The price bands are made of the cheapest offers: they lie apart, each starts and ends at one,
	// and every product's falls in one. What a band counts is checked by applying it.
	var cheapest []int64
	for p := range w.matches(q, relax{price: true}) {
		cheapest = append(cheapest, p.offers[0].price)
	}
	covered, last := 0, int64(-1)
	for _, b := range res.Prices {
		var in []int64
		for _, c := range cheapest {
			if c >= b.MinMinor && c <= b.MaxMinor {
				in = append(in, c)
			}
		}
		if b.MinMinor <= last || len(in) == 0 || slices.Min(in) != b.MinMinor ||
			slices.Max(in) != b.MaxMinor {
			t.Errorf("price band %+v of the cheapest offers %v (bands %+v)", b, in, res.Prices)
		}
		covered, last = covered+len(in), b.MaxMinor
	}
	if covered != len(cheapest) || len(res.Prices) > 5 {
		t.Errorf("%d price bands cover %d of %d products", len(res.Prices), covered, len(cheapest))
	}
	checkBands(t, db, tenant, q.params(t), res.Prices)
	checkAttributeFacet(t, w, q, res)
}

type bucket struct {
	products int64
	min, max float64
}

func checkAttributeFacet(t *testing.T, w world, q query, res search.Results) {
	t.Helper()
	want := map[string]bucket{}
	count := func(m map[*product][]offer, only func(key string) bool) {
		for p := range m {
			for key, v := range p.values {
				if !v.filterable || v.typ == catalog.TypeText || !only(key) {
					continue
				}
				name, n := key+"/"+v.option, v.number
				switch v.typ {
				case catalog.TypeBoolean:
					name, n = fmt.Sprintf("%s/%v", key, v.flag), 0
				case catalog.TypeEnum:
					n = 0
				default:
					name = key + "/"
				}
				b, seen := want[name]
				if !seen {
					b = bucket{min: n, max: n}
				}
				want[name] = bucket{b.products + 1, min(b.min, n), max(b.max, n)}
			}
		}
	}
	for _, k := range q.keys {
		count(w.matches(q, relax{key: k}), func(key string) bool { return key == k })
	}
	count(w.matches(q, relax{}), func(key string) bool { return !slices.Contains(q.keys, key) })

	got := map[string]bucket{}
	var order []string // the keys, as they first appear
	for _, r := range res.Attributes {
		b := bucket{products: r.Products}
		name := r.Key + "/"
		switch {
		case r.OptionValue != nil:
			name += *r.OptionValue
		case r.BoolValue != nil:
			name += fmt.Sprint(*r.BoolValue)
		default:
			b.min, b.max = number(t, *r.MinValue), number(t, *r.MaxValue)
		}
		got[name] = b
		if !slices.Contains(order, r.Key) {
			order = append(order, r.Key)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("attribute facet:\n got %v\nwant %v", got, want)
	}
	filtered := slices.DeleteFunc(slices.Clone(q.keys), func(k string) bool {
		return !slices.Contains(order, k)
	})
	if !slices.Equal(order[:len(filtered)], filtered) {
		t.Errorf("the filtered attributes %v do not lead the facet: %v", filtered, order)
	}
}

var sorts = []search.Sort{search.Relevance, search.Newest, search.PriceLowToHigh,
	search.PriceHighToLow, search.Title}

// randomSearch is the i-th search of the property tests: a pure function of i.
func randomSearch(t testing.TB, w world, i int) (query, search.Params) {
	t.Helper()
	r := rand.New(rand.NewPCG(uint64(i), 2))
	q := w.randomQuery(r)
	p := q.params(t)
	p.Sort = sorts[r.IntN(len(sorts))]
	if p.Sort == search.Relevance && p.Text == "" {
		p.Sort = sorts[1+r.IntN(len(sorts)-1)]
	}
	p.Limit = 5 + r.IntN(search.MaxPageSize-4)
	return q, p
}

// Random searches over the seeded marketplace: every page of the hits (with each hit's cheapest
// offer, seller and colors), the count and all four facets agree with the oracle.
func TestSearchAgreesWithTheOracle(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	db := d.Platform(t, platform.RoleApp)
	w := dump(t, d, tn.ID)
	found := 0
	check := func(t *testing.T, q query, p search.Params) {
		first, hits := walk(t, db, tn.ID, p)
		checkHits(t, w, q, cmp.Or(p.Sort, search.Newest), hits)
		checkFacets(t, db, tn.ID, w, q, first)
	}
	t.Run("everything", func(t *testing.T) {
		t.Parallel()
		for _, s := range sorts[1:] {
			check(t, query{}, search.Params{Sort: s, Limit: 40})
		}
	})
	for i := range 60 {
		q, p := randomSearch(t, w, i)
		if len(w.matches(q, relax{})) > 0 {
			found++
		}
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			defer func() {
				if t.Failed() {
					t.Logf("search %d: %s, sort %s, %d a page", i, q, p.Sort, p.Limit)
				}
			}()
			check(t, q, p)
		})
	}
	if found < 40 {
		t.Errorf("only %d of the 60 random searches find anything", found)
	}
}

// demanding is a search with every kind of filter, so every facet runs.
func demanding(t testing.TB, d *testpg.DB, electronics int64) search.Request {
	t.Helper()
	category := d.PublicID(t, "catalog.categories", electronics)
	lo, price := 1.0, int64(1_000)
	storage, err := catalog.InRange("storage_gb", decimal(t, &lo), nil)
	if err != nil {
		t.Fatal(err)
	}
	system, err := catalog.HasOption("os", "ios", "android")
	if err != nil {
		t.Fatal(err)
	}
	return request(t, search.Params{Category: &category, MinPrice: &price, Limit: 10,
		Sort: search.PriceLowToHigh, Attributes: []catalog.AttributeFilter{storage, system}})
}

// A results page (hits, count, four facets with one more statement per filtered attribute, colors)
// is one network round trip, and the sequential path answers every search identically.
func TestSearchIsOneRoundTripAndSameOnBothPaths(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	wire, turns := d.PlatformCounting(t, platform.RoleApp)
	sequential := d.PlatformSequential(t, platform.RoleApp)
	heavy := demanding(t, d, tn.Categories["electronics"])
	run(t, wire, tn.ID, heavy) // prepare the statements on the connection
	before := turns.Count()
	got := run(t, wire, tn.ID, heavy)[0]
	if n := turns.Count() - before; n != 1 {
		t.Errorf("a results page took %d round trips, want 1", n)
	}
	if len(got.Hits) != 10 || got.Next == "" || len(got.Brands) == 0 || len(got.Prices) == 0 ||
		len(got.Categories) == 0 || len(got.Attributes) == 0 {
		t.Errorf("the demanding search is too undemanding: %d hits of %d, %d brands, %d bands, %d "+
			"categories", len(got.Hits), got.Total, len(got.Brands), len(got.Prices),
			len(got.Categories))
	}
	if s := wire.Stats(); s.SequentialPipelines != 0 || s.WirePipelines == 0 {
		t.Errorf("the wire path fell back: %+v", s)
	}
	w := dump(t, d, tn.ID)
	requests := []search.Request{heavy}
	for i := range 8 {
		_, p := randomSearch(t, w, 1000+i)
		requests = append(requests, request(t, p))
	}
	for i, r := range requests {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			a, b := run(t, wire, tn.ID, r)[0], run(t, sequential, tn.ID, r)[0]
			if !reflect.DeepEqual(a, b) {
				t.Errorf("the sequential path answers differently:\nwire %+v\nseq  %+v", a, b)
			}
		})
	}
}

// Searches whose composed statements differ only in which optional block of another module is on
// (the same number and types of parameters) share a pipeline and a warm statement cache, in both
// orders: each answers its own question.
func TestSearchesOfCollidingShapesDoNotShareStatements(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	db := d.Platform(t, platform.RoleApp)
	w := dump(t, d, tn.ID)
	price := w.products[len(w.products)/2].offers[0].price
	category := w.categories[0].public
	lo := 8.0
	pairs := map[string][2]query{
		// sellers.PublishedOffers composed into search's statements
		"price floor or ceiling": {{min: &price}, {max: &price}},
		// catalog.Matches composed into search's and, through them, into catalog's and sellers'
		"word or brand":     {{word: alphaWords(w.products[0])[0]}, {brands: w.brands[:1]}},
		"category or brand": {{category: &category}, {brands: w.brands[:1]}},
		// two attribute filters of one shape of VALUES rows
		"range floor or ceiling": {
			{keys: []string{"memory_gb"}, attrs: map[string]want{"memory_gb": {lo: &lo}}},
			{keys: []string{"memory_gb"}, attrs: map[string]want{"memory_gb": {hi: &lo}}}},
	}
	for name, pair := range pairs {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var requests []search.Request
			for _, q := range pair {
				p := q.params(t)
				p.Sort, p.Limit = search.PriceLowToHigh, search.MaxPageSize
				requests = append(requests, request(t, p))
			}
			if reflect.DeepEqual(w.matches(pair[0], relax{}), w.matches(pair[1], relax{})) {
				t.Fatal("both searches find the same: the pair tests nothing")
			}
			for round := range 3 {
				i, j := round%2, 1-round%2
				got := run(t, db, tn.ID, requests[i], requests[j])
				for k, q := range []query{pair[i], pair[j]} {
					m := w.matches(q, relax{})
					checkFacets(t, db, tn.ID, w, q, got[k])
					first := ordered(m, search.PriceLowToHigh)
					checkHits(t, w, q, search.PriceLowToHigh,
						pageOr(t, db, tn.ID, q, got[k], len(first)))
				}
			}
		})
	}
}

// pageOr returns the hits of the page when it is the whole result, and walks the search otherwise.
func pageOr(t *testing.T, db *platform.DB, tenant platform.TenantID, q query, got search.Results,
	total int) []search.Hit {
	t.Helper()
	if total <= search.MaxPageSize {
		return got.Hits
	}
	p := q.params(t)
	p.Sort, p.Limit = search.PriceLowToHigh, search.MaxPageSize
	_, hits := walk(t, db, tenant, p)
	if !reflect.DeepEqual(hits[:len(got.Hits)], got.Hits) {
		t.Fatal("the page differs from the start of the walk")
	}
	return hits
}

// Every statement of a search carries the tenant predicate itself: a role that bypasses row-level
// security gets the same answers as the application's, and another marketplace's category or brands
// find nothing.
func TestSearchStaysInsideTheMarketplace(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ts := d.Seeded(t)
	mine, theirs := ts[0], ts[1]
	app := d.Platform(t, platform.RoleApp)
	unguarded := d.Platform(t, platform.RoleOperator) // BYPASSRLS
	w := dump(t, d, mine.ID)
	requests := []search.Request{request(t, search.Params{}),
		demanding(t, d, mine.Categories["electronics"])}
	for i := range 8 {
		_, p := randomSearch(t, w, 2000+i)
		requests = append(requests, request(t, p))
	}
	for i, r := range requests {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			a, b := run(t, app, mine.ID, r)[0], run(t, unguarded, mine.ID, r)[0]
			if !reflect.DeepEqual(a, b) {
				t.Errorf("leans on row-level security:\napp      %+v\nbypassed %+v", a, b)
			}
		})
	}
	foreign := d.PublicID(t, "catalog.categories", theirs.Categories["electronics"])
	for _, db := range []*platform.DB{app, unguarded} {
		got := run(t, db, mine.ID, request(t, search.Params{Category: &foreign}))[0]
		if got.Total != 0 || len(got.Hits)+len(got.Brands)+len(got.Categories)+len(got.Prices)+
			len(got.Attributes) != 0 {
			t.Errorf("another marketplace's category finds %+v", got)
		}
	}
}

// The largest price a listing may have is searched, faceted and paged like any other; nothing above
// it is accepted.
func TestSearchAtTheLargestPrice(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	db := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	const largest = int64(1_000_000_000_000_000)
	set := func(price int64) error {
		_, err := op.Exec(`UPDATE sellers.listings SET price_minor = $2 WHERE id =
			(SELECT id FROM sellers.listings WHERE tenant_id = $1 AND state = 'published'
			ORDER BY id LIMIT 1)`, int64(tn.ID), price)
		return err
	}
	if got := platform.Constraint(set(largest + 1)); got != "listings_price_bounded" {
		t.Fatalf("a price above the bound: constraint %q", got)
	}
	if err := set(largest); err != nil {
		t.Fatal(err)
	}
	price := largest
	got := run(t, db, tn.ID, request(t, search.Params{MinPrice: &price}))[0]
	if len(got.Hits) != 1 || got.Hits[0].FromPriceMinor != largest || got.Total != 1 {
		t.Fatalf("searching at the largest price: %+v", got.Hits)
	}
	all := run(t, db, tn.ID, request(t, search.Params{Sort: search.PriceHighToLow, Limit: 1}))[0]
	if len(all.Prices) == 0 || all.Next == "" {
		t.Fatalf("price bands %+v of %d products", all.Prices, all.Total)
	}
	// a product may count in several bands, so each is checked by applying it
	checkBands(t, db, tn.ID, search.Params{}, all.Prices)
}
