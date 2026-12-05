// Package sellers owns seller accounts (a party of the tenants module: a person or an
// organization), their single fulfillment location and their listings (a seller's offer of a
// catalog variant).
//
// Composition idioms (the same in every module; see ARCHITECTURE.md, "Composition"):
//   - Operations are methods of Ops, a tenant-bound view of a shared pipeline: In(p,
//     tenant).Method(...) queues
//
// one typed step and returns its future. The orchestrator owns the transaction; steps never begin
// one.
//   - A step takes values from earlier steps as runtime.Arg (future.Arg()), so ids flow between
//     modules on the
//     server, in the same round trip. Plain values are runtime.Val(v).
//   - Data of other modules arrives as their public queries (catalog.VariantCards,
//     tenants.PartyDirectory),
//     composed into this module's SQL here, never through their tables.
package sellers

import (
	"embed"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers/internal/sellersdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/runtime"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "sellers", FS: migrations, Dir: "migrations"}
}

type (
	Seller            = sellersdb.Seller
	SellerSummary     = sellersdb.SellerSummary
	StateCount        = sellersdb.StateCount
	ListingInput      = sellersdb.ListingInput
	ListingRef        = sellersdb.ListingRef
	Listing           = sellersdb.Listing
	PublishedListing  = sellersdb.PublishedListing
	PublishBlocker    = sellersdb.PublishBlocker
	StorefrontListing = sellersdb.StorefrontListing
)

// Seller and listing states.
const (
	SellerPending   = "pending"
	SellerActive    = "active"
	SellerSuspended = "suspended"
	SellerClosed    = "closed"

	ListingDraft     = "draft"
	ListingPublished = "published"
	ListingPaused    = "paused"
	ListingEnded     = "ended"
)

// Listing conditions.
const (
	ConditionNew         = "new"
	ConditionLikeNew     = "like_new"
	ConditionUsed        = "used"
	ConditionRefurbished = "refurbished"
)

// ConstraintNeedsActiveSeller names the deferred constraint that refuses a commit leaving a
// published listing behind a seller that is not active (see platform.Constraint).
const ConstraintNeedsActiveSeller = "published_listings_need_an_active_seller"

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *sellersdb.Pipeline
	tenant platform.TenantID
}

// In returns the sellers' operations on p for the tenant.
func In(p *runtime.Pipeline, tenant platform.TenantID) Ops {
	return Ops{sellersdb.WrapPipeline(p), tenant}
}

// OpenSeller opens a seller account for a party (a value of the tenants module's RegisterPerson or
// RegisterOrganization: party.Arg()). It starts pending; Activate it once it has a fulfillment
// location.
func (o Ops) OpenSeller(party runtime.Arg[int64], slug string) *runtime.RowFuture[int64] {
	return o.pl.OpenSeller(int64(o.tenant), party, slug)
}

// SetFulfillmentLocation sets (or replaces) the seller's one location.
func (o Ops) SetFulfillmentLocation(seller runtime.Arg[int64], country, region, city, postalCode,
	addressLine string) *runtime.ExecFuture {
	return o.pl.SetFulfillmentLocation(int64(o.tenant), seller, country, region, city, postalCode,
		addressLine)
}

// Activate lets a pending or suspended seller sell. Zero rows are affected when it has no location
// yet.
func (o Ops) Activate(seller runtime.Arg[int64]) *runtime.ExecFuture {
	return o.pl.ActivateSeller(int64(o.tenant), seller)
}

// Suspend suspends an active seller. Its published listings must be paused in the same transaction
// (PauseListings): the database refuses the commit otherwise.
func (o Ops) Suspend(seller int64, reason string) *runtime.ExecFuture {
	return o.pl.SuspendSeller(reason, int64(o.tenant), seller)
}

// PauseListings pauses every published listing of the seller.
func (o Ops) PauseListings(seller int64) *runtime.ExecFuture {
	return o.pl.PauseSellerListings(int64(o.tenant), seller)
}

// Seller reads one seller account with its party's name (tenants' party directory, composed).
func (o Ops) Seller(id int64) *runtime.RowFuture[Seller] {
	return o.pl.GetSeller(tenants.PartyDirectory(o.tenant), int64(o.tenant), id)
}

// SellerCursor continues Sellers after a row; the zero value is the first page.
type SellerCursor = sellersdb.ListSellersSeek

// NextSellerCursor is the cursor after the last seller of a page.
func NextSellerCursor(last SellerSummary) SellerCursor {
	return sellersdb.ListSellersSeekAfter(last, sellersdb.ListSellersOrder{})
}

// Sellers returns a page of sellers by slug.
func (o Ops) Sellers(after SellerCursor, limit int) *runtime.SliceFuture[SellerSummary] {
	return o.pl.ListSellers(sellersdb.ListSellersParams{
		Parties: tenants.PartyDirectory(o.tenant), TenantID: int64(o.tenant), After: after,
		Limit: int64(limit),
	})
}

// ListingCounts counts a seller's listings per state.
func (o Ops) ListingCounts(seller int64) *runtime.SliceFuture[StateCount] {
	return o.pl.SellerListingCounts(int64(o.tenant), seller)
}

// ImportListings upserts a seller's listings (as drafts), naming each variant by its catalog SKU. A
// SKU the catalog does not offer (unknown, or its product is not active) is skipped: assert the row
// count to refuse that.
func (o Ops) ImportListings(seller int64,
	listings []ListingInput) *runtime.SliceFuture[ListingRef] {
	return o.pl.ImportListings(int64(o.tenant), seller, listings, catalog.VariantCards(o.tenant))
}

func (o Ops) Listing(id int64) *runtime.RowFuture[Listing] {
	return o.pl.GetListing(int64(o.tenant), id)
}

func (o Ops) ChangePrice(listing, priceMinor int64) *runtime.ExecFuture {
	return o.pl.ChangeListingPrice(priceMinor, int64(o.tenant), listing)
}

// Publish puts drafts and paused listings live when their seller is active and the catalog offers
// their variant; it returns the listings that went live.
func (o Ops) Publish(ids []int64) *runtime.SliceFuture[PublishedListing] {
	return o.pl.PublishListings(int64(o.tenant), ids, catalog.VariantCards(o.tenant))
}

// PublishBlockers explains why a listing cannot be published.
func (o Ops) PublishBlockers(listing int64) *runtime.SliceFuture[PublishBlocker] {
	return o.pl.PublishBlockers(int64(o.tenant), listing, catalog.VariantCards(o.tenant))
}

func (o Ops) End(listing int64) *runtime.ExecFuture {
	return o.pl.EndListing(int64(o.tenant), listing)
}

// StorefrontSort is the order of a storefront page: PriceAsc, PriceDesc, or the zero value (listing
// id).
type StorefrontSort = sellersdb.StorefrontListingsOrder

// PriceAsc sorts a storefront page by price, lowest first; PriceDesc highest first. The listing id
// breaks ties.
var (
	PriceAsc = sellersdb.StorefrontListingsOrderOf(
		sellersdb.StorefrontListingsOrderByPriceMinor.Asc())
	PriceDesc = sellersdb.StorefrontListingsOrderOf(
		sellersdb.StorefrontListingsOrderByPriceMinor.Desc())
)

// StorefrontCursor continues a storefront page; the zero value is the first page.
type StorefrontCursor = sellersdb.StorefrontListingsSeek

// NextStorefrontCursor is the cursor after the last listing of a page sorted by sort.
func NextStorefrontCursor(last StorefrontListing, sort StorefrontSort) StorefrontCursor {
	return sellersdb.StorefrontListingsSeekAfter(last, sort)
}

// Storefront returns a page of live listings with their catalog card and seller name. categories,
// when not nil, is a query of category ids to restrict to (catalog.CategorySubtree).
func (o Ops) Storefront(categories *runtime.Query, sort StorefrontSort, after StorefrontCursor,
	limit int) *runtime.SliceFuture[StorefrontListing] {
	var buf [1]sellersdb.StorefrontListingsOption
	opts := buf[:0]
	if categories != nil {
		opts = append(opts, sellersdb.InCategories(*categories))
	}
	return o.pl.StorefrontListings(sellersdb.StorefrontListingsParams{
		TenantID: int64(o.tenant), Parties: tenants.PartyDirectory(o.tenant),
		Cards: catalog.VariantCards(o.tenant),
		Sort:  sort, After: after, Limit: int64(limit),
	}, opts...)
}
