// Package sellers owns seller accounts (a party of the tenants module: a person or an
// organization), their single fulfillment location and their listings (a seller's offer of a
// catalog variant).
//
// Composition idioms (the same in every module; see ARCHITECTURE.md, "Composition"):
//   - Operations are methods of Ops, a tenant-bound view of a shared pipeline:
//     In(p, tenant).Method(...) queues one typed step and returns its future. The orchestrator owns
//     the transaction; steps never begin one.
//   - A step takes values from earlier steps as runtime.Arg (future.Arg()), so ids flow between
//     modules on the server, in the same round trip. Plain values are runtime.Val(v).
//   - Data of other modules arrives as their public queries (catalog.SellableVariants,
//     tenants.PartyDirectory), composed into this module's SQL here, never through their tables.
package sellers

import (
	"embed"
	"errors"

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
	Seller           = sellersdb.Seller
	SellerSummary    = sellersdb.SellerSummary
	StateCount       = sellersdb.StateCount
	ListingInput     = sellersdb.ListingInput
	ListingRef       = sellersdb.ListingRef
	Listing          = sellersdb.Listing
	PublishedListing = sellersdb.PublishedListing
	PublishBlocker   = sellersdb.PublishBlocker
	ProductOffer     = sellersdb.ProductOffer
	PriceBand        = sellersdb.PriceBand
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

// RuleReadCommitted is the label of the assertion that fails Suspend and Publish in a transaction
// that is not READ COMMITTED (platform.AssertionLabel recognises it). What keeps a published
// listing from standing behind a seller that is not active (Publish holds the seller row, Suspend
// waits for it and then pauses) relies on the statement after the wait seeing what the writer it
// waited for committed, which only a per-statement snapshot gives.
const RuleReadCommitted = "seller rules run read committed"

// Listing conditions.
const (
	ConditionNew         = "new"
	ConditionLikeNew     = "like_new"
	ConditionUsed        = "used"
	ConditionRefurbished = "refurbished"
)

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

// Suspension is a seller's suspension, readable after the pipeline ran.
type Suspension struct{ paused *runtime.ExecFuture }

// Paused is how many of the seller's listings went off sale with it.
func (s *Suspension) Paused() (int64, error) { return s.paused.RowsAffected() }

// Suspend suspends an active seller and pauses its published listings: two statements, the second
// after the first so that it sees every publication the first waited for (Publish holds the seller
// row until its transaction ends, SuspendSeller needs it exclusively). The pipeline fails when the
// seller is not active, and so does a transaction that is not READ COMMITTED (RuleReadCommitted:
// the second statement would reuse the snapshot of the caller's earlier statements and miss a
// publication that committed meanwhile). Nothing but this method suspends a seller, which is what
// keeps a listing from being published behind a seller that is not active.
func (o Ops) Suspend(seller int64, reason string) *Suspension {
	platform.RequireReadCommitted(o.pl.Runtime(), RuleReadCommitted)
	o.pl.SuspendSeller(reason, int64(o.tenant), seller).AssertRows(1).Label("suspend seller")
	return &Suspension{o.pl.PauseSellerListings(int64(o.tenant), seller)}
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

// PriceHistory is what records, in the pipeline of a write of asking prices and after it, that the
// listings of asking have their asking price from now on: pricing.FollowAskingPrices (this module
// cannot name pricing, which composes its offers). asking is a query with the columns listing_id
// bigint and price_minor bigint. Every write of an asking price takes one and queues it, so that
// no path that sets an asking price can leave the history behind; the future it returns counts
// the listings whose price changed. The write has locked the rows of the listings it wrote until
// its transaction ends (an UPDATE, or an upsert, does): the changes of one listing's price take
// turns on it, which is what keeps the history one chain.
type PriceHistory func(p *runtime.Pipeline, tenant platform.TenantID,
	asking runtime.Query) *runtime.ExecFuture

// ErrNoPriceHistory fails the pipeline of a write of asking prices queued without a PriceHistory.
var ErrNoPriceHistory = errors.New("sellers: an asking price written without its price history")

// unrecorded reports a write of asking prices queued without a history, and fails its pipeline
// (ErrNoPriceHistory: it rolls back, the write included).
func (o Ops) unrecorded(history PriceHistory) bool {
	if history == nil {
		o.pl.Runtime().Abort(ErrNoPriceHistory)
	}
	return history == nil
}

// ImportListings upserts a seller's listings (as drafts), naming each variant by its catalog SKU,
// and queues history for their asking prices (see PriceHistory). A SKU the catalog does not offer
// (unknown, or its product is not active) is skipped: assert the row count to refuse that.
func (o Ops) ImportListings(seller int64, listings []ListingInput,
	history PriceHistory) *runtime.SliceFuture[ListingRef] {
	imported := o.pl.ImportListings(int64(o.tenant), seller, listings,
		catalog.SellableVariants(o.tenant))
	if o.unrecorded(history) {
		return imported
	}
	skus := make([]string, len(listings))
	for i, l := range listings {
		skus[i] = l.SellerSKU
	}
	history(o.pl.Runtime(), o.tenant,
		sellersdb.AskingPricesOfImportQuery(int64(o.tenant), seller, skus))
	return imported
}

func (o Ops) Listing(id int64) *runtime.RowFuture[Listing] {
	return o.pl.GetListing(int64(o.tenant), id)
}

// ChangePrice changes the asking price of a listing that has not ended (the pipeline fails with
// the label "change price" for any other) and queues history for it (see PriceHistory), whose
// future it returns: a row when the price changed, none when it was the price in force (a retry).
func (o Ops) ChangePrice(listing, priceMinor int64, history PriceHistory) *runtime.ExecFuture {
	changed := o.pl.ChangeListingPrice(priceMinor, int64(o.tenant), listing).AssertRows(1).Label(
		"change price")
	if o.unrecorded(history) {
		return changed
	}
	return history(o.pl.Runtime(), o.tenant, sellersdb.AskingPriceOfQuery(int64(o.tenant), listing))
}

// Publish puts drafts and paused listings live when their seller is active and the catalog offers
// their variant; it returns the listings that went live. It holds each seller row until the
// transaction ends, so that a concurrent Suspend waits and then pauses what this publishes. It
// fails the pipeline in a transaction that is not READ COMMITTED, like Suspend, its partner.
func (o Ops) Publish(ids []int64) *runtime.SliceFuture[PublishedListing] {
	platform.RequireReadCommitted(o.pl.Runtime(), RuleReadCommitted)
	return o.pl.PublishListings(int64(o.tenant), ids, catalog.SellableVariants(o.tenant))
}

// PublishBlockers explains why a listing cannot be published.
func (o Ops) PublishBlockers(listing int64) *runtime.SliceFuture[PublishBlocker] {
	return o.pl.PublishBlockers(int64(o.tenant), listing, catalog.SellableVariants(o.tenant))
}

func (o Ops) End(listing int64) *runtime.ExecFuture {
	return o.pl.EndListing(int64(o.tenant), listing)
}

// ProductOffers lists the live offers of one product, cheapest first, at most limit of them. The
// product id may be forwarded from an earlier step of the same pipeline.
func (o Ops) ProductOffers(product runtime.Arg[int64],
	limit int) *runtime.SliceFuture[ProductOffer] {
	return o.pl.ProductOffers(catalog.SellableVariants(o.tenant), product,
		PublishedOffers(o.tenant, PriceRange{}), tenants.PartyDirectory(o.tenant), int64(limit))
}

// PriceFacet spreads the products of the scope (a query of product ids, column product_id) over at
// most bands price bands by their cheapest live offer; a band counts the products with any live
// offer in it.
func (o Ops) PriceFacet(scope runtime.Query, bands int) *runtime.SliceFuture[PriceBand] {
	return o.pl.PriceFacet(scope, catalog.VariantProducts(o.tenant),
		PublishedOffers(o.tenant, PriceRange{}), int32(bands))
}
