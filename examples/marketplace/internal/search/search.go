// Package search answers a shopper's search: the products that match and are on offer, what they
// cost and who sells them, how many there are, and the facets that narrow them down.
//
// It owns no table. Its statements are made of the public queries of catalog (matching products,
// their variants), sellers (live offers) and tenants (party names), and its step queues everything
// one results page shows on the caller's pipeline, so the page costs one round trip however many
// facets it has.
package search

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search/internal/searchdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/runtime"
)

// Bounds of what one results page counts and lists.
const (
	// MaxCount is how far matching products are counted.
	MaxCount = 10_000

	maxBrandCounts = 20
	priceBands     = 5
)

// Product is one result: a product with its cheapest offer within the price range.
type Product = searchdb.Hit

// Hit is one result as a card shows it.
type Hit struct {
	Product
	Colors []string // the colors the product comes in
}

// Results is everything a results page shows.
type Results struct {
	Hits  []Hit
	Next  string // the cursor of the following page; empty on the last one
	Total int64  // matching products on offer, counted up to MaxCount
	More  bool   // there are more than Total

	// The facets. Each counts the products that satisfy every filter but its own, so that the
	// alternatives to a filter stay visible.
	Categories []catalog.CategoryCount // the subcategories of the searched category
	Brands     []catalog.BrandCount    // the largest, and the selected ones
	// Prices are bands of the products' cheapest offers; each counts the products with any offer
	// in it, which is what the search finds with the band as its price range.
	Prices []sellers.PriceBand
	// the filtered attributes first, in the order they were given
	Attributes []catalog.AttributeFacetRow
}

// Ops is search's view of a pipeline for one tenant.
type Ops struct {
	p      *runtime.Pipeline
	tenant platform.TenantID
}

// In returns the search operations on p for the tenant.
func In(p *runtime.Pipeline, tenant platform.TenantID) Ops { return Ops{p, tenant} }

// Pending is a search queued on a pipeline; Get reads it once the pipeline ran.
type Pending struct {
	request    Request
	hits       *runtime.SliceFuture[searchdb.Hit]
	swatches   *runtime.SliceFuture[catalog.Swatch]
	total      *runtime.RowFuture[int64]
	categories *runtime.SliceFuture[catalog.CategoryCount]
	brands     *runtime.SliceFuture[catalog.BrandCount]
	prices     *runtime.SliceFuture[sellers.PriceBand]
	attributes []*runtime.SliceFuture[catalog.AttributeFacetRow]
}

// Search queues one results page: the hits, their colors, the count and the facets.
func (o Ops) Search(r Request) *Pending {
	r = r.withDefaults()
	cat, sel := catalog.In(o.p, o.tenant), sellers.In(o.p, o.tenant)
	q := searchdb.WrapPipeline(o.p)
	variants := catalog.VariantProducts(o.tenant)
	offers := sellers.PublishedOffers(o.tenant, r.price)
	// sold is the products that satisfy f and have an offer in the price range.
	sold := func(f catalog.MatchFilter) runtime.Query {
		return searchdb.SoldProductsQuery(catalog.Matches(o.tenant, f), variants, offers)
	}
	all := sold(r.match)
	page := searchdb.HitsParams{
		Products: catalog.Matches(o.tenant, r.match), Variants: variants, Offers: offers,
		Parties: tenants.PartyDirectory(o.tenant),
		Sort:    r.sort.order(), After: r.after,
		Limit: int64(r.limit) + 1, // one more tells whether there is a next page
	}
	anyBrand := r.match
	anyBrand.Brands = nil

	s := &Pending{
		request:    r,
		hits:       q.Hits(page),
		swatches:   cat.Swatches(searchdb.HitsQuery(page)),
		total:      q.CountProducts(all, r.countTo+1),
		categories: cat.CategoryFacet(r.match.Category, all),
		brands:     cat.BrandFacet(sold(anyBrand), maxBrandCounts, r.match.Brands...),
		prices:     sel.PriceFacet(catalog.Matches(o.tenant, r.match), priceBands),
	}
	filtered := r.match.Attributes.Keys()
	for _, key := range filtered {
		others := r.match
		others.Attributes = r.match.Attributes.Without(key)
		s.attributes = append(s.attributes, cat.AttributeFacetOf(sold(others), key))
	}
	s.attributes = append(s.attributes, cat.AttributeFacet(all, filtered...))
	return s
}

// Get returns the page, once the pipeline it was queued on has run.
func (s *Pending) Get() (Results, error) {
	var res Results
	var err error
	hits := platform.Get(&err, s.hits)
	swatches := platform.Get(&err, s.swatches)
	res.Total = platform.Get(&err, s.total)
	res.Categories = platform.Get(&err, s.categories)
	res.Brands = platform.Get(&err, s.brands)
	res.Prices = platform.Get(&err, s.prices)
	for _, f := range s.attributes {
		res.Attributes = append(res.Attributes, platform.Get(&err, f)...)
	}
	if err != nil {
		return Results{}, err
	}
	res.Total, res.More = capped(res.Total, s.request.countTo)
	if len(hits) > s.request.limit {
		hits = hits[:s.request.limit]
		res.Next = cursorAfter(hits[len(hits)-1], s.request.sort)
	}
	colors := make(map[int64][]string, len(hits))
	for _, w := range swatches {
		colors[w.ProductID] = append(colors[w.ProductID], w.Color)
	}
	res.Hits = make([]Hit, len(hits))
	for i, h := range hits {
		res.Hits[i] = Hit{h, colors[h.ProductID]}
	}
	return res, nil
}

// capped turns a count taken up to bound+1 into what a page says about it.
func capped(count, bound int64) (total int64, more bool) {
	return min(count, bound), count > bound
}
