package search_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// Searches over marketplaces built for them: the cases the generated data does not have.

// checkBands checks the price facet by what it is for: applying a band, as the price range of the
// same search, finds as many products as the band says.
func checkBands(t *testing.T, db *platform.DB, tenant platform.TenantID, p search.Params,
	bands []sellers.PriceBand) {
	t.Helper()
	applied := make([]search.Request, len(bands))
	for i, b := range bands {
		p.MinPrice, p.MaxPrice, p.Cursor = &b.MinMinor, &b.MaxMinor, ""
		applied[i] = request(t, p)
	}
	for i, got := range run(t, db, tenant, applied...) {
		if got.Total != bands[i].Products || got.More {
			t.Errorf("price band %+v: applying it finds %d products", bands[i], got.Total)
		}
	}
}

// The price facet spreads the products over five bands of their cheapest price; a product also
// counts in every other band one of its offers falls in, so applying a band finds what it says.
func TestPriceBandsCountWhatApplyingThemFinds(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	for _, price := range []int64{100, 200, 300, 400, 500, 600} {
		s.Product(t, "One price", price)
	}
	s.Product(t, "Cheap and dear", 100, 500)
	db := d.Platform(t, platform.RoleApp)
	got := run(t, db, s.Tenant, request(t, search.Params{}))[0]
	want := []sellers.PriceBand{{MinMinor: 100, MaxMinor: 200, Products: 3},
		{MinMinor: 300, MaxMinor: 300, Products: 1}, {MinMinor: 400, MaxMinor: 400, Products: 1},
		{MinMinor: 500, MaxMinor: 500, Products: 2}, {MinMinor: 600, MaxMinor: 600, Products: 1}}
	if !slices.Equal(got.Prices, want) {
		t.Errorf("bands %+v, want %+v", got.Prices, want)
	}
	checkBands(t, db, s.Tenant, search.Params{}, got.Prices)
}

// The brand facet lists twenty brands at most, the selected ones first and always: also one too
// small for the list, and one that nothing else of the search matches. The largest follow.
func TestBrandFacetKeepsTheSelectedBrands(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	branded := func(slug, title string, products int) {
		for range products {
			s.Exec(t, `UPDATE catalog.products SET brand_id = $2 WHERE id = $1`,
				s.Product(t, title, 1), s.Brand(t, slug))
		}
	}
	for i := range 21 {
		branded(fmt.Sprintf("big%02d", i), "widget", 2)
	}
	branded("small", "widget", 1)
	branded("absent", "gadget", 1)
	db := d.Platform(t, platform.RoleApp)
	listed := func(brands ...string) (slugs []string, counts map[string]int64) {
		t.Helper()
		got := run(t, db, s.Tenant, request(t, search.Params{Text: "widget", Brands: brands}))[0]
		counts = map[string]int64{}
		for i, b := range got.Brands {
			slugs, counts[b.Slug] = append(slugs, b.Slug), b.Products
			if i > 0 && !brandsInOrder(brands, got.Brands[i-1], b) {
				t.Errorf("brands out of order, %v selected: %+v", brands, got.Brands)
			}
		}
		return slugs, counts
	}
	if slugs, counts := listed(); len(slugs) != 20 || counts["big00"] != 2 ||
		slices.Contains(slugs, "small") {
		t.Errorf("the facet of no selection: %v", counts)
	}
	slugs, counts := listed("small", "absent", "no-such-brand")
	if len(slugs) != 20 || counts["small"] != 1 || counts["absent"] != 0 ||
		!slices.Equal(slugs[:3], []string{"small", "absent", "big00"}) {
		t.Errorf("the facet of a selection: %v", slugs)
	}
}

// By relevance the best match comes first, page after page.
func TestRelevanceListsTheBestMatchFirst(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	// created from the middling match to the best and the worst, so that no order of creation or
	// of ids is the order of relevance
	want := []string{"widget widget", "widget widget widget", "widget"}
	for _, title := range want {
		s.Product(t, title, 1)
	}
	want[0], want[1] = want[1], want[0]
	db := d.Platform(t, platform.RoleApp)
	for _, limit := range []int{1, 3} {
		_, hits := walk(t, db, s.Tenant, search.Params{Text: "widget", Limit: limit})
		var got []string
		for _, h := range hits {
			got = append(got, h.Title)
		}
		if !slices.Equal(got, want) || !(hits[0].Rank > hits[1].Rank &&
			hits[1].Rank > hits[2].Rank && hits[2].Rank > 0) {
			t.Errorf("%d a page: %q (%+v)", limit, got, hits)
		}
	}
}

// Products are counted up to the bound of the request (MaxCount); past it a page only says that
// there are more.
func TestCountStopsAtItsBound(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	db := d.Platform(t, platform.RoleApp)
	all := request(t, search.Params{Limit: 1})
	total := run(t, db, tn.ID, all)[0].Total
	bounds := []int64{total + 1, total, total - 1, 1}
	requests := make([]search.Request, len(bounds))
	for i, bound := range bounds {
		requests[i] = search.CountingTo(all, bound)
	}
	for i, got := range run(t, db, tn.ID, requests...) {
		if got.Total != min(total, bounds[i]) || got.More != (total > bounds[i]) {
			t.Errorf("%d products counted to %d: total %d, more %v", total, bounds[i], got.Total,
				got.More)
		}
	}
}

// The zero Request is the search for everything on offer, as the zero Params ask for it.
func TestZeroRequestSearchesEverything(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	got := run(t, d.Platform(t, platform.RoleApp), tn.ID, search.Request{},
		request(t, search.Params{}))
	if len(got[0].Hits) != search.DefaultPageSize || !reflect.DeepEqual(got[0], got[1]) {
		t.Errorf("the zero request finds %+v\nwant %+v", got[0], got[1])
	}
}

// What a page or a facet can show, a search can ask for: the database refuses exactly the values
// the search's constructors refuse.
func TestDatabaseAdmitsWhatSearchCanFilterOn(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	product := s.Product(t, "Subject", 1)
	attribute := func(key, kind string) int64 {
		return s.ID(t, `INSERT INTO catalog.attribute_definitions (tenant_id, category_id, key,
				label, value_type) VALUES ($1, $2, $3, 'L', $4) RETURNING id`,
			s.Tenant, s.Category, key, kind)
	}
	enum, text := attribute("choice", "enum"), attribute("words", "text")
	op := d.Open(t, platform.RoleOperator, false)
	insert := func(query string, args ...any) error {
		_, err := op.Exec(query, args...)
		return err
	}
	option := func(key string) func(string) error {
		return func(v string) error {
			_, err := catalog.HasOption(key, v)
			return err
		}
	}
	bytes64 := strings.Repeat("é", 32)
	for _, bound := range []struct {
		name, constraint  string
		longest           string
		tooLong           []string
		store, askedAbout func(string) error
	}{
		{"attribute key", "attribute_definitions_key_length",
			"k" + strings.Repeat("x", 63), []string{"k" + strings.Repeat("x", 64)},
			func(v string) error {
				return insert(`INSERT INTO catalog.attribute_definitions (tenant_id, category_id,
					key, label, value_type) VALUES ($1, $2, $3, 'L', 'boolean')`,
					s.Tenant, s.Category, v)
			},
			func(v string) error {
				_, err := catalog.HasFlag(v, true)
				return err
			}},
		{"option value", "attribute_options_value_length", bytes64, []string{bytes64 + "x"},
			func(v string) error {
				return insert(`INSERT INTO catalog.attribute_options (tenant_id, attribute_id,
					value, label) VALUES ($1, $2, $3, 'L')`, s.Tenant, enum, v)
			}, option("choice")},
		{"text value", "product_attribute_values_text_length", bytes64,
			[]string{bytes64 + "x", ""},
			func(v string) error {
				return insert(`INSERT INTO catalog.product_attribute_values (tenant_id,
					product_id, attribute_id, value_type, text_value)
					VALUES ($1, $2, $3, 'text', $4)
					ON CONFLICT (tenant_id, product_id, attribute_id)
					DO UPDATE SET text_value = EXCLUDED.text_value`, s.Tenant, product, text, v)
			}, option("words")},
		{"brand slug", "brands_slug_length",
			strings.Repeat("b", 64), []string{strings.Repeat("b", 65)},
			func(v string) error {
				return insert(`INSERT INTO catalog.brands (tenant_id, slug, name)
					VALUES ($1, $2, 'B')`, s.Tenant, v)
			},
			func(v string) error {
				_, err := search.NewRequest(search.Params{Brands: []string{v}})
				return err
			}},
	} {
		if err := errors.Join(bound.store(bound.longest),
			bound.askedAbout(bound.longest)); err != nil {
			t.Errorf("%s %q: %v", bound.name, bound.longest, err)
		}
		for _, v := range bound.tooLong {
			stored, asked := bound.store(v), bound.askedAbout(v)
			// an empty text breaks no length but the same constraint
			if got := platform.Constraint(stored); got != bound.constraint || asked == nil {
				t.Errorf("%s %q: stored %v, asked about %v", bound.name, v, stored, asked)
			}
		}
	}

	// Titles are sort keys that travel in cursors: the longest pages, a longer one is not stored.
	longest := strings.Repeat("\U0001D11E", catalog.MaxTitleLength)
	title := `UPDATE catalog.products SET title = $2 WHERE id = $1`
	if got := platform.Constraint(insert(title, product, longest+"x")); got !=
		"products_title_length" {
		t.Errorf("a title past the bound: constraint %q", got)
	}
	s.Exec(t, title, product, longest)
	s.Product(t, longest, 1)
	_, hits := walk(t, d.Platform(t, platform.RoleApp), s.Tenant,
		search.Params{Sort: search.Title, Limit: 1})
	if len(hits) != 2 || hits[1].Title != longest {
		t.Errorf("paged %d hits by the longest title", len(hits))
	}
}

// Creation times are sort keys that travel in cursors: the newest sort pages past the earliest
// and the latest, and a time beyond either is not stored.
func TestNewestPagesAtTheBoundsOfCreationTimes(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	const create = `UPDATE catalog.products SET created_at = $2 WHERE id = $1`
	earliest := time.Unix(0, 0)
	var product int64
	// two of each, so that a page ends, and its cursor is made, at either bound
	for _, at := range []time.Time{earliest, earliest, catalog.LatestCreated,
		catalog.LatestCreated} {
		product = s.Product(t, "At a bound", 1)
		s.Exec(t, create, product, at)
	}
	_, hits := walk(t, d.Platform(t, platform.RoleApp), s.Tenant,
		search.Params{Sort: search.Newest, Limit: 1})
	if len(hits) != 4 {
		t.Errorf("paged %d hits", len(hits))
	}
	op := d.Open(t, platform.RoleOperator, false)
	for _, beyond := range []any{earliest.Add(-time.Microsecond),
		catalog.LatestCreated.Add(time.Microsecond), "-infinity", "infinity"} {
		_, err := op.Exec(create, product, beyond)
		if got := platform.Constraint(err); got != "products_created_at_bounded" {
			t.Errorf("created at %v: constraint %q (%v)", beyond, got, err)
		}
	}
}

// The results of a read that failed are its error, not an empty page.
func TestSearchOfAFailedRead(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	failed := errors.New("failed")
	var pending *search.Pending
	err := d.Platform(t, platform.RoleApp).Read(context.Background(), tn.ID,
		func(p *runtime.Pipeline) error {
			pending = search.In(p, tn.ID).Search(search.Request{})
			return failed
		})
	got, readErr := pending.Get()
	if !errors.Is(err, failed) || !errors.Is(readErr, failed) || len(got.Hits) != 0 ||
		got.Total != 0 {
		t.Errorf("read %v: results %+v, %v", err, got, readErr)
	}
}
