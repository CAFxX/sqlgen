// Package pricing owns what a buyer pays: the history of a listing's price (the price at any
// time), promotions (a share or an amount off the price of one seller's listings or of all),
// coupons (codes for the promotions that need one, with limits in all and per buyer) and the record
// of their redemptions.
//
// A listing carries its seller's asking price (the sellers module's; search shows it). Pricing
// records how that price changed, one non-overlapping period at a time from the write that set
// the first one (every write of asking prices queues FollowAskingPrices), so that "the price at
// time t" has an answer, and what is taken off it. EffectivePrices and PricedOffers (contract.go)
// are the queries other modules compose; the steps below are what writes.
//
// Composition idioms (the same in every module; see ARCHITECTURE.md, "Composition"): operations are
// methods of Ops, a tenant-bound view of a shared pipeline, and queue typed steps whose futures
// and forwarded values (sqlgen.Arg) cross modules; the orchestrator owns the transaction.
package pricing

import (
	"embed"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing/internal/pricingdb"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "pricing", FS: migrations, Dir: "migrations"}
}

type (
	PricePeriod = pricingdb.PricePeriod
	Promotion   = pricingdb.Promotion
	Coupon      = pricingdb.Coupon
	Terms       = pricingdb.Terms
	Quoted      = pricingdb.Quoted
)

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *pricingdb.Pipeline
	tenant int64
}

// In returns the pricing operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{pricingdb.WrapPipeline(p), int64(tenant)}
}

// What a failed step is, for the use case to tell a buyer; see AsRefusal.
const labelRedeem = "pricing: redeem"

// RuleReadCommitted is the label of the assertion that fails FollowAskingPrices and Redeem in a
// transaction that is not READ COMMITTED (platform.AssertionLabel recognises it). Both take a
// lock first and then read what the writer they waited for committed (the period it opened, the
// redemption it recorded), which only a per-statement snapshot lets them see.
const RuleReadCommitted = "pricing rules run read committed"

// Refusal is a reason pricing refused a step, as the use case that queued it reads it from the
// error of the pipeline (the whole pipeline is rolled back).
type Refusal int

const (
	// CouponUnavailable: no such coupon, or it, or its promotion, has ended or is outside its
	// window, or its redemptions are used up.
	CouponUnavailable Refusal = iota + 1
	// PartyLimitReached: the party has redeemed the coupon as often as it may.
	PartyLimitReached
	// PriceOverlaps: the listing has a price period open that begins at or after the change (in
	// the future: a bypassing writer's, or one of a clock set back), which is not ended.
	PriceOverlaps
	// TooManyPromotions: the marketplace has MaxAutomaticPromotions already.
	TooManyPromotions
)

// AsRefusal reports which refusal err is, when it is one.
func AsRefusal(err error) (Refusal, bool) {
	if platform.AssertionLabel(err) == labelRedeem {
		return CouponUnavailable, true
	}
	switch platform.Constraint(err) {
	case "coupons_redemptions_within_limit":
		return CouponUnavailable, true
	case "redemptions_within_party_limit":
		return PartyLimitReached, true
	case "listing_prices_one_open":
		return PriceOverlaps, true
	case "too_many_automatic_promotions":
		return TooManyPromotions, true
	}
	return 0, false
}

// FollowAskingPrices is the price history's half of every write of asking prices: it is a
// sellers.PriceHistory, which the sellers module's writes of asking prices require and queue in
// their own pipeline, after the write. asking is their query of the listings they wrote (columns
// listing_id, price_minor). For each listing whose price in force is not its asking price it ends
// the open period and opens one at that price, at the instant the change is made (the database's
// statement_timestamp(): not the start of the transaction, which may be long before); a new
// listing gets its first period. What the price was at an instant that had passed when the change
// committed never changes; the instants between the change and its commit do (the new period
// starts at the change and is seen from the commit), so a caller keeps that short. A listing whose
// price in force is its asking price is left alone, so a retry is harmless. Changes of one listing
// take turns on the listing's row, which the write locked (see sellers.PriceHistory), and see what
// the change they waited for committed (the transaction must be READ COMMITTED:
// RuleReadCommitted), so each ends the period the one before it opened, as does a second change
// in one transaction; a period that begins after the change is not ended (PriceOverlaps). It
// returns the future of the periods it opened: one per listing whose price changed.
func FollowAskingPrices(p *sqlgen.Pipeline, tenant platform.TenantID,
	asking sqlgen.Query) *sqlgen.ExecFuture {
	platform.RequireReadCommitted(p, RuleReadCommitted)
	pl := pricingdb.WrapPipeline(p)
	at := pl.EndOpenPrices(asking, int64(tenant)).Arg()
	return pl.StartPrices(int64(tenant), at, asking)
}

// MaxPage bounds a page of a list: a limit is clamped to 1..MaxPage.
const MaxPage = 200

func page(limit int) int64 { return int64(min(max(limit, 1), MaxPage)) }

// PriceHistory lists the periods a listing had a price, the latest first, at most limit of them.
func (o Ops) PriceHistory(listing int64, limit int) *sqlgen.SliceFuture[PricePeriod] {
	return o.pl.PriceHistory(o.tenant, listing, page(limit))
}

// MaxQuoteListings bounds the listings of one Quote.
const MaxQuoteListings = 200

// Quote is the price of each listing at the instant, as PricedOffers defines it (a listing that is
// not on sale has no row). It takes between 1 and MaxQuoteListings listings, with positive ids.
func (o Ops) Quote(at Instant, listings []int64) (*sqlgen.SliceFuture[Quoted], error) {
	if len(listings) < 1 || len(listings) > MaxQuoteListings {
		return nil, bad("%d listings (1 to %d allowed)", len(listings), MaxQuoteListings)
	}
	for _, l := range listings {
		if l < 1 {
			return nil, bad("listing %d", l)
		}
	}
	return o.pl.Quote(PricedOffers(platform.TenantID(o.tenant), at), listings), nil
}

// CreatePromotion creates a promotion and returns its id.
func (o Ops) CreatePromotion(s PromotionSpec) *sqlgen.RowFuture[int64] {
	var bps *int32
	var amount *int64
	switch s.discount.kind {
	case KindPercent:
		bps = &s.discount.percentBps
	case KindFixed:
		amount = &s.discount.amountMinor
	}
	return o.pl.CreatePromotion(o.tenant, s.needsCoupon, s.name, s.discount.kind, bps, amount,
		s.seller, s.window.start, s.window.end)
}

// EndPromotion ends a promotion (and with it its coupons) and returns its id: nothing when it had
// ended already.
func (o Ops) EndPromotion(id int64) *sqlgen.SliceFuture[int64] {
	return o.pl.EndPromotion(o.tenant, id)
}

// Promotions lists a page of promotions, oldest first, those after the id afterID.
func (o Ops) Promotions(afterID int64, limit int) *sqlgen.SliceFuture[Promotion] {
	return o.pl.ListPromotions(o.tenant, afterID, page(limit))
}

// CreateCoupon creates a coupon of a promotion that needs one (the database refuses another).
func (o Ops) CreateCoupon(promotion sqlgen.Arg[int64], s CouponSpec) *sqlgen.RowFuture[int64] {
	return o.pl.CreateCoupon(o.tenant, promotion, string(s.code), s.maxRedemptions, s.maxPerParty)
}

// Coupon reads a coupon by its code.
func (o Ops) Coupon(code CouponCode) *sqlgen.RowFuture[Coupon] {
	return o.pl.GetCoupon(o.tenant, string(code))
}

// Redeem redeems the coupon for a party (a person or organization of the tenants module; a
// forwarded value is fine) for the reference, the checkout's idempotency key, and returns the id of
// the redemption: a coupon is redeemed once for a reference, and a repeat (a retry) finds that
// redemption again and records nothing. What it redeemed is Redeemed(code, reference), which any
// later statement of the pipeline can compose. When the coupon is unavailable (CouponUnavailable:
// unknown, ended, outside its window or used up) or the party has used its share
// (PartyLimitReached) the pipeline fails and rolls back, nothing is counted, and of any number of
// concurrent redemptions exactly as many succeed as the limits allow: the statement counts the
// redemption against both limits, and the constraints of the counters refuse it past either.
func (o Ops) Redeem(code CouponCode, party sqlgen.Arg[int64],
	reference CheckoutReference) *sqlgen.RowFuture[int64] {
	if reference == (CheckoutReference{}) {
		panic("pricing: Redeem of the zero CheckoutReference (ParseCheckoutReference makes one)")
	}
	platform.RequireReadCommitted(o.pl.Runtime(), RuleReadCommitted)
	ref := reference.s
	o.pl.LockRedemption(string(code), ref, o.tenant)
	o.pl.RecordRedemption(o.tenant, string(code), ref, party)
	return o.pl.RedemptionOf(o.tenant, string(code), ref, party).AssertFound().Label(labelRedeem)
}

// Query is the reference as the query Unredeem reads (a column reference, one row).
func (r CheckoutReference) Query() sqlgen.Query { return pricingdb.ReferenceQuery(r.s) }

// Unredeem gives back what the reference redeemed (reference is a query with a column reference:
// CheckoutReference.Query, or another module's contract): the redemption no longer counts against
// the limits of the coupon and of the party. It is idempotent, and nothing happens for a reference
// that redeemed no coupon. A reference that gave its redemption back cannot redeem that coupon
// again (CouponUnavailable).
func (o Ops) Unredeem(reference sqlgen.Query) *sqlgen.ExecFuture {
	return o.pl.Unredeem(o.tenant, reference)
}

// RedeemedTerms reads the terms of what the coupon redeemed for the reference (DiscountFrom makes a
// Discount of them), as Redeemed defines it.
func (o Ops) RedeemedTerms(code CouponCode, reference CheckoutReference) *sqlgen.RowFuture[Terms] {
	return o.pl.RedeemedTerms(Redeemed(platform.TenantID(o.tenant), &code, reference))
}
