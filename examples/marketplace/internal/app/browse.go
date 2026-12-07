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
	theCart        = "cart"
	theOrder       = "order"
)

// notFound turns the failed assertion that a page's subject exists into ErrNotFound.
func notFound(err error) error {
	var ae *runtime.AssertionError
	if errors.As(err, &ae) {
		switch ae.Label {
		case theMarketplace, theCategory, theProduct, theCart, theOrder:
			return fmt.Errorf("%w: no such %s", ErrNotFound, ae.Label)
		}
	}
	return err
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
	page.Marketplace = platform.Get(&err, market)
	if breadcrumb != nil {
		page.Breadcrumb = platform.Get(&err, breadcrumb)
	}
	page.Subcategories = platform.Get(&err, subcategories)
	page.Results = platform.Get(&err, results)
	return page, err
}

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
	Related     []catalog.Related      // only products that are on sale
	Contents    catalog.BundleContents // empty unless the product is a bundle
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
		contents   catalog.Contents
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
		contents = cat.BundleComponents(id.Arg())
		offers = sellers.In(p, tenant).ProductOffers(id.Arg(), MaxOffers)
		return nil
	})
	if err != nil {
		return ProductPage{}, notFound(err)
	}
	page.Marketplace = platform.Get(&err, market)
	page.Product = platform.Get(&err, detail)
	page.Breadcrumb = platform.Get(&err, breadcrumb)
	page.Variants = platform.Get(&err, variants)
	page.Images = platform.Get(&err, images)
	page.Attributes = platform.Get(&err, attributes)
	page.Related = platform.Get(&err, related)
	page.Contents = platform.Get(&err, contents)
	page.Offers = platform.Get(&err, offers)
	return page, err
}
