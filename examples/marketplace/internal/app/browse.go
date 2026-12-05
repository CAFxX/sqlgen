package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/runtime"
)

// The read side: what a shopper sees. Each page is read on one snapshot in one round trip.

// ErrNotFound is the error of a page whose subject the marketplace does not have, or does not show.
var ErrNotFound = errors.New("not found")

// Labels of the assertions that mean ErrNotFound.
const (
	theMarketplace = "marketplace"
	theCategory    = "category"
	theProduct     = "product"
)

// notFound turns the failed assertion that a page's subject exists into ErrNotFound.
func notFound(err error) error {
	var ae *runtime.AssertionError
	if errors.As(err, &ae) {
		switch ae.Label {
		case theMarketplace, theCategory, theProduct:
			return fmt.Errorf("%w: no such %s", ErrNotFound, ae.Label)
		}
	}
	return err
}

// into stores the result of a future in dst, unless an earlier one already failed.
func into[T any](err *error, dst *T, f interface{ Get() (T, error) }) {
	if *err == nil {
		*dst, *err = f.Get()
	}
}

// SearchPage is everything a search or category page shows.
type SearchPage struct {
	Marketplace   tenants.Tenant
	Breadcrumb    []catalog.CategoryCrumb // down to the searched category; empty without one
	Subcategories []catalog.Category      // of the searched category; the roots without one
	Results       search.Results
}

// Search reads a results page: the marketplace, where in the category tree the shopper is, and the
// hits with their count, facets and colors.
func (a *App) Search(ctx context.Context, tenant platform.TenantID,
	r search.Request) (page SearchPage, err error) {
	var (
		market        *runtime.RowFuture[tenants.Tenant]
		breadcrumb    *runtime.SliceFuture[catalog.CategoryCrumb]
		subcategories *runtime.SliceFuture[catalog.Category]
		results       *search.Pending
	)
	err = a.db.Read(ctx, tenant, func(p *runtime.Pipeline) error {
		cat := catalog.In(p, tenant)
		market = tenants.In(p, tenant).Tenant().AssertFound().Label(theMarketplace)
		if category := r.Category(); category != nil {
			id := cat.CategoryID(*category).AssertFound().Label(theCategory)
			breadcrumb = cat.Breadcrumb(id.Arg())
		}
		subcategories = cat.Children(r.Category())
		results = search.In(p, tenant).Search(r)
		return nil
	})
	if err != nil {
		return SearchPage{}, notFound(err)
	}
	into(&err, &page.Marketplace, market)
	if breadcrumb != nil {
		into(&err, &page.Breadcrumb, breadcrumb)
	}
	into(&err, &page.Subcategories, subcategories)
	into(&err, &page.Results, resultsOf{results})
	return page, err
}

// resultsOf adapts a pending search to into.
type resultsOf struct{ *search.Pending }

func (r resultsOf) Get() (search.Results, error) { return r.Results() }

// MaxOffers bounds the offers a product page lists, the cheapest ones.
const MaxOffers = 50

// ProductPage is everything a product page shows.
type ProductPage struct {
	Marketplace tenants.Tenant
	Product     catalog.ProductDetail
	Breadcrumb  []catalog.CategoryCrumb
	Variants    []catalog.Variant
	Images      []catalog.Image
	Attributes  []catalog.ProductAttribute
	Related     []catalog.Related         // only products that are on sale
	Components  []catalog.BundleComponent // empty unless the product is a bundle
	Offers      []sellers.ProductOffer
}

// shownRelations are the relations a product page lists.
var shownRelations = []string{catalog.CompatibleWith, catalog.AccessoryTo, catalog.ReplacementFor,
	catalog.SubstituteFor}

// ProductPage reads the page of the product on sale with the public id. The id is resolved by the
// first step and forwarded to every other one on the server (the breadcrumb through a second
// forwarded value, the product's category), so naming the product from the outside costs no extra
// round trip.
func (a *App) ProductPage(ctx context.Context, tenant platform.TenantID,
	product platform.PublicID) (page ProductPage, err error) {
	var (
		market     *runtime.RowFuture[tenants.Tenant]
		detail     *runtime.RowFuture[catalog.ProductDetail]
		breadcrumb *runtime.SliceFuture[catalog.CategoryCrumb]
		variants   *runtime.SliceFuture[catalog.Variant]
		images     *runtime.SliceFuture[catalog.Image]
		attributes *runtime.SliceFuture[catalog.ProductAttribute]
		related    *runtime.SliceFuture[catalog.Related]
		components *runtime.SliceFuture[catalog.BundleComponent]
		offers     *runtime.SliceFuture[sellers.ProductOffer]
	)
	err = a.db.Read(ctx, tenant, func(p *runtime.Pipeline) error {
		cat := catalog.In(p, tenant)
		market = tenants.In(p, tenant).Tenant().AssertFound().Label(theMarketplace)
		id := cat.ActiveProductID(product).AssertFound().Label(theProduct)
		detail = cat.Product(id.Arg())
		breadcrumb = cat.Breadcrumb(cat.CategoryOf(id.Arg()).Arg())
		variants = cat.Variants(id.Arg())
		images = cat.Images(id.Arg())
		attributes = cat.Attributes(id.Arg())
		related = cat.RelatedForSale(id.Arg(), shownRelations...)
		components = cat.BundleComponents(id.Arg())
		offers = sellers.In(p, tenant).ProductOffers(id.Arg(), MaxOffers)
		return nil
	})
	if err != nil {
		return ProductPage{}, notFound(err)
	}
	into(&err, &page.Marketplace, market)
	into(&err, &page.Product, detail)
	into(&err, &page.Breadcrumb, breadcrumb)
	into(&err, &page.Variants, variants)
	into(&err, &page.Images, images)
	into(&err, &page.Attributes, attributes)
	into(&err, &page.Related, related)
	into(&err, &page.Components, components)
	into(&err, &page.Offers, offers)
	return page, err
}
