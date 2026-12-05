package search_test

import (
	"cmp"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// The oracle: a marketplace's catalog and live offers, dumped with plain queries on the control
// plane, and the meaning of a search written in Go over them.

type offer struct {
	listing, price int64
	seller         string
}

type value struct {
	typ, option string // option: the enum value or the text
	number      float64
	flag        bool
	filterable  bool
}

type product struct {
	id, category, created int64
	public                platform.PublicID
	title, brand          string
	words                 []string
	titleAt               int // position in the database's order by (title, public_id)
	offers                []offer
	colors                []string
	values                map[string]value // by attribute key
}

type category struct {
	id, parent int64 // parent 0: a root
	public     platform.PublicID
}

type world struct {
	products   []*product // those on sale: active, with a live offer
	categories []category
	brands     []string
}

// scan runs a query for the tenant and calls row once per row.
func scan(t testing.TB, db *sql.DB, query string, tenant platform.TenantID,
	row func(scan func(...any) error) error) {
	t.Helper()
	rows, err := db.Query(query, int64(tenant))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := row(rows.Scan); err != nil {
			t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func words(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func dump(t testing.TB, d *testpg.DB, tenant platform.TenantID) world {
	t.Helper()
	op := d.Open(t, platform.RoleOperator, false)
	var w world
	byID := map[int64]*product{}
	scan(t, op, `SELECT p.id, p.public_id, p.title, p.description, COALESCE(b.slug, ''),
			p.category_id, (extract(epoch FROM p.created_at) * 1000000)::bigint,
			row_number() OVER (ORDER BY p.title, p.public_id)
		FROM catalog.products p
		LEFT JOIN catalog.brands b ON b.tenant_id = p.tenant_id AND b.id = p.brand_id
		WHERE p.tenant_id = $1 AND p.status = 'active' ORDER BY p.id`, tenant,
		func(scan func(...any) error) error {
			p := &product{values: map[string]value{}}
			var description string
			err := scan(&p.id, &p.public, &p.title, &description, &p.brand, &p.category, &p.created,
				&p.titleAt)
			p.words = words(p.title + " " + description)
			byID[p.id] = p
			return err
		})
	scan(t, op, `SELECT v.product_id, l.id, l.price_minor, pa.display_name
		FROM sellers.listings l
		JOIN sellers.sellers s ON s.tenant_id = l.tenant_id AND s.id = l.seller_id
		JOIN tenants.parties pa ON pa.tenant_id = s.tenant_id AND pa.id = s.party_id
		JOIN catalog.variants v ON v.tenant_id = l.tenant_id AND v.id = l.variant_id
		WHERE l.tenant_id = $1 AND l.state = 'published' AND s.status = 'active'
		ORDER BY l.price_minor, l.id`, tenant, func(scan func(...any) error) error {
		var id int64
		var o offer
		err := scan(&id, &o.listing, &o.price, &o.seller)
		if p := byID[id]; p != nil {
			p.offers = append(p.offers, o)
		}
		return err
	})
	scan(t, op, `SELECT DISTINCT product_id, color FROM catalog.variants
		WHERE tenant_id = $1 AND color IS NOT NULL ORDER BY product_id, color`, tenant,
		func(scan func(...any) error) error {
			var id int64
			var color string
			err := scan(&id, &color)
			if p := byID[id]; p != nil {
				p.colors = append(p.colors, color)
			}
			return err
		})
	scan(t, op, `SELECT v.product_id, d.key, d.value_type, d.is_filterable,
			COALESCE(o.value, v.text_value, ''), COALESCE(v.int_value, v.dec_value, 0)::float8,
			COALESCE(v.bool_value, false)
		FROM catalog.product_attribute_values v
		JOIN catalog.attribute_definitions d ON d.tenant_id = v.tenant_id AND d.id = v.attribute_id
		LEFT JOIN catalog.attribute_options o ON o.tenant_id = v.tenant_id AND o.id = v.option_id
		WHERE v.tenant_id = $1`, tenant, func(scan func(...any) error) error {
		var id int64
		var key string
		var v value
		err := scan(&id, &key, &v.typ, &v.filterable, &v.option, &v.number, &v.flag)
		if p := byID[id]; p != nil {
			p.values[key] = v
		}
		return err
	})
	scan(t, op, `SELECT id, public_id, COALESCE(parent_id, 0) FROM catalog.categories
		WHERE tenant_id = $1 ORDER BY id`, tenant, func(scan func(...any) error) error {
		var c category
		err := scan(&c.id, &c.public, &c.parent)
		w.categories = append(w.categories, c)
		return err
	})
	scan(t, op, `SELECT slug FROM catalog.brands WHERE tenant_id = $1 ORDER BY slug`, tenant,
		func(scan func(...any) error) error {
			var b string
			err := scan(&b)
			w.brands = append(w.brands, b)
			return err
		})
	for _, p := range byID {
		if len(p.offers) > 0 {
			w.products = append(w.products, p)
		}
	}
	slices.SortFunc(w.products, func(a, b *product) int { return cmp.Compare(a.id, b.id) })
	if len(w.products) < 50 {
		t.Fatalf("only %d products on sale: the oracle tests little", len(w.products))
	}
	return w
}

func (w world) categoryByPublic(id platform.PublicID) category {
	i := slices.IndexFunc(w.categories, func(c category) bool { return c.public == id })
	return w.categories[i]
}

// within reports whether the category is root or below it.
func (w world) within(id, root int64) bool {
	for id != 0 {
		if id == root {
			return true
		}
		id = w.categories[slices.IndexFunc(w.categories,
			func(c category) bool { return c.id == id })].parent
	}
	return false
}

// want is the requirement of one attribute filter.
type want struct {
	options []string
	flag    *bool
	lo, hi  *float64
}

func (f want) holds(v value) bool {
	switch {
	case !v.filterable:
		return false
	case f.flag != nil:
		return v.typ == catalog.TypeBoolean && v.flag == *f.flag
	case f.options != nil:
		return slices.Contains(f.options, v.option)
	}
	numeric := v.typ == catalog.TypeInteger || v.typ == catalog.TypeDecimal
	return numeric && (f.lo == nil || v.number >= *f.lo) && (f.hi == nil || v.number <= *f.hi)
}

// query is a search as the oracle understands it.
type query struct {
	word     string
	category *platform.PublicID
	brands   []string
	keys     []string // of attrs, in the order given
	attrs    map[string]want
	min, max *int64
}

func (q query) params(t testing.TB) search.Params {
	t.Helper()
	p := search.Params{Text: q.word, Category: q.category, Brands: q.brands, MinPrice: q.min,
		MaxPrice: q.max}
	for _, key := range q.keys {
		f := q.attrs[key]
		var filter catalog.AttributeFilter
		var err error
		switch {
		case f.flag != nil:
			filter, err = catalog.HasFlag(key, *f.flag)
		case f.options != nil:
			filter, err = catalog.HasOption(key, f.options...)
		default:
			filter, err = catalog.InRange(key, decimal(t, f.lo), decimal(t, f.hi))
		}
		if err != nil {
			t.Fatal(err)
		}
		p.Attributes = append(p.Attributes, filter)
	}
	return p
}

// decimal is a bound of the oracle as a filter takes it. The oracle reckons in float64, which the
// small numbers of the generated data survive; nil stays nil.
func decimal(t testing.TB, bound *float64) *platform.Decimal {
	t.Helper()
	if bound == nil {
		return nil
	}
	d, err := platform.ParseDecimal(strconv.FormatFloat(*bound, 'f', -1, 64))
	if err != nil {
		t.Fatalf("bound %v: %v", *bound, err)
	}
	return &d
}

// number is a bound of a facet as the oracle reckons.
func number(t testing.TB, d platform.Decimal) float64 {
	t.Helper()
	f, err := strconv.ParseFloat(d.String(), 64)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// relax says which filter a facet leaves out.
type relax struct {
	brands, price bool
	key           string
}

// matches returns the products on sale that satisfy q less what r leaves out, each with its offers
// within the price range.
func (w world) matches(q query, r relax) map[*product][]offer {
	got := map[*product][]offer{}
products:
	for _, p := range w.products {
		if q.word != "" && !slices.Contains(p.words, q.word) {
			continue
		}
		if q.category != nil && !w.within(p.category, w.categoryByPublic(*q.category).id) {
			continue
		}
		if !r.brands && len(q.brands) > 0 && !slices.Contains(q.brands, p.brand) {
			continue
		}
		for key, f := range q.attrs {
			if v, ok := p.values[key]; key != r.key && (!ok || !f.holds(v)) {
				continue products
			}
		}
		var offers []offer
		for _, o := range p.offers {
			inRange := (q.min == nil || o.price >= *q.min) && (q.max == nil || o.price <= *q.max)
			if r.price || inRange {
				offers = append(offers, o)
			}
		}
		if len(offers) > 0 {
			got[p] = offers
		}
	}
	return got
}

// ordered is the matches in the order of the sort (any order for Relevance, whose rank only the
// database knows).
func ordered(m map[*product][]offer, sort search.Sort) []*product {
	ids := func(a, b *product) int { return slices.Compare(a.public[:], b.public[:]) }
	all := make([]*product, 0, len(m))
	for p := range m {
		all = append(all, p)
	}
	slices.SortFunc(all, func(a, b *product) int {
		switch sort {
		case search.Newest:
			return cmp.Or(cmp.Compare(b.created, a.created), ids(b, a))
		case search.PriceLowToHigh:
			return cmp.Or(cmp.Compare(m[a][0].price, m[b][0].price), ids(a, b))
		case search.PriceHighToLow:
			return cmp.Or(cmp.Compare(m[b][0].price, m[a][0].price), ids(b, a))
		case search.Title:
			return cmp.Compare(a.titleAt, b.titleAt)
		}
		return ids(a, b)
	})
	return all
}

// alphaWords are the words of a product the text filter can ask for without the tokenizer of the
// database having a say.
func alphaWords(p *product) []string {
	return slices.DeleteFunc(slices.Clone(p.words), func(s string) bool {
		notAlpha := func(r rune) bool { return r < 'a' || r > 'z' }
		return len(s) < 3 || strings.IndexFunc(s, notAlpha) >= 0
	})
}

// randomQuery draws filters from the properties of a product on sale (so most searches find
// something) and widens them at random.
func (w world) randomQuery(r *rand.Rand) query {
	anchor := w.products[r.IntN(len(w.products))]
	q := query{attrs: map[string]want{}}
	if ws := alphaWords(anchor); len(ws) > 0 && r.IntN(3) == 0 {
		q.word = ws[r.IntN(len(ws))]
	}
	if r.IntN(2) == 0 {
		for id := anchor.category; id != 0; {
			c := w.categories[slices.IndexFunc(w.categories,
				func(c category) bool { return c.id == id })]
			q.category = &c.public
			if r.IntN(2) == 0 {
				break
			}
			id = c.parent
		}
	}
	if anchor.brand != "" && r.IntN(3) == 0 {
		q.brands = []string{anchor.brand}
		if other := w.brands[r.IntN(len(w.brands))]; r.IntN(2) == 0 && other != anchor.brand {
			q.brands = append(q.brands, other)
		}
	}
	keys := make([]string, 0, len(anchor.values))
	for k, v := range anchor.values {
		if v.filterable {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for _, key := range keys[:min(len(keys), r.IntN(3))] {
		v := anchor.values[key]
		var f want
		switch v.typ {
		case catalog.TypeBoolean:
			f.flag = &v.flag
		case catalog.TypeInteger, catalog.TypeDecimal:
			lo, hi := v.number-float64(r.IntN(3)*8), v.number+float64(r.IntN(3)*8)
			f.lo, f.hi = &lo, &hi
			switch r.IntN(3) {
			case 0:
				f.lo = nil
			case 1:
				f.hi = nil
			}
		default:
			f.options = []string{v.option}
			other := w.products[r.IntN(len(w.products))].values[key]
			if other.option != "" && other.option != v.option {
				f.options = append(f.options, other.option)
			}
		}
		q.keys, q.attrs[key] = append(q.keys, key), f
	}
	if r.IntN(3) == 0 {
		price := anchor.offers[r.IntN(len(anchor.offers))].price
		lo, hi := max(0, price-r.Int64N(20_000)), price+r.Int64N(20_000)
		q.min, q.max = &lo, &hi
		switch r.IntN(3) {
		case 0:
			q.min = nil
		case 1:
			q.max = nil
		}
	}
	return q
}

func (q query) String() string {
	s := fmt.Sprintf("word=%q brands=%v", q.word, q.brands)
	if q.category != nil {
		s += " category=" + q.category.String()
	}
	for _, k := range q.keys {
		f := q.attrs[k]
		s += fmt.Sprintf(" %s=%v", k, f.options)
		for _, b := range []*float64{f.lo, f.hi} {
			if b != nil {
				s += fmt.Sprintf("/%v", *b)
			}
		}
		if f.flag != nil {
			s += fmt.Sprintf("/%v", *f.flag)
		}
	}
	for _, b := range []*int64{q.min, q.max} {
		if b != nil {
			s += fmt.Sprintf(" price/%d", *b)
		}
	}
	return s
}
