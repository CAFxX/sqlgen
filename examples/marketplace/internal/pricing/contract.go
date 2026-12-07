package pricing

import (
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing/internal/pricingdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/runtime"
)

// The public query contracts of pricing: what a buyer pays for the live offers of the marketplace,
// for search, carts and checkout to compose. They carry the tenant predicate themselves; they are
// not an access boundary (row-level security is), and their columns are a documented contract that
// pricing's tests pin. They are views of every live offer: a statement that composes one names the
// listings it wants (WHERE listing_id IN (...), or one per row of a driving table, as Quote does),
// so that its work grows with those and not with the marketplace.

// Instant is the time a price is read at: Now, the instant the statement that composes the query
// runs (by the database's clock: what a checkout pays), or At a given time (a quote of the past).
type Instant struct{ at *time.Time }

// Now is the instant the composing statement runs (statement_timestamp()).
func Now() Instant { return Instant{} }

// At is the given instant.
func At(t time.Time) Instant {
	u := t.UTC()
	return Instant{&u}
}

// EffectivePrices is the price of every live offer (sellers.PublishedOffers) at the instant: that
// of the period of the listing's history that contains it. An offer whose history has no such
// period (the instant is before the write of its first asking price) had no price then, and has no
// row.
//
// Columns:
//
//	listing_id  bigint  the listing (see sellers.PublishedOffers)
//	seller_id   bigint
//	variant_id  bigint
//	price_minor bigint  in the marketplace's currency, integer minor units
func EffectivePrices(tenant platform.TenantID, at Instant) runtime.Query {
	return pricingdb.EffectivePricesQuery(sellers.PublishedOffers(tenant, sellers.PriceRange{}),
		int64(tenant), at.at)
}

// PricedOffers is EffectivePrices with the best of the promotions that apply by themselves at the
// instant (inside their window, of the listing's seller or of the whole marketplace): the one that
// takes the most off the price, the oldest on a tie. A promotion that needs a coupon is not in it:
// it is redeemed (Ops.Redeem) and applied by the checkout, which composes Redeemed.
//
// Columns:
//
//	listing_id     bigint  the listing
//	seller_id      bigint
//	variant_id     bigint
//	price_minor    bigint  the price before any promotion (EffectivePrices)
//	discount_minor bigint  what the promotion takes off it; 0 without one
//	promotion_id   bigint  NULL without a promotion
//	payable_minor  bigint  price_minor - discount_minor
func PricedOffers(tenant platform.TenantID, at Instant) runtime.Query {
	return pricingdb.PricedOffersQuery(EffectivePrices(tenant, at), int64(tenant), at.at)
}

// Redeemed is the promotion that the coupon with the code redeemed for the reference (Ops.Redeem):
// one row, or none when it redeemed nothing for it or code is nil (no coupon). A statement later in
// the pipeline of the redemption sees it.
//
// Columns:
//
//	promotion_id bigint
//	kind         text    'percent' or 'fixed' (KindPercent, KindFixed)
//	percent_bps  int     the share off, in basis points, for 'percent'; NULL otherwise
//	amount_minor bigint  the amount off, for 'fixed'; NULL otherwise
//	seller_id    bigint  the seller whose listings it applies to; NULL: every seller's
func Redeemed(tenant platform.TenantID, code *CouponCode,
	reference CheckoutReference) runtime.Query {
	return pricingdb.RedeemedQuery(int64(tenant), (*string)(code), reference.s)
}

// Redeemable is the promotion of the coupon with the code when the party could redeem it now: the
// coupon and its promotion active and inside its window, with redemptions left, of which the
// party has not used its share. One row, or none (code nil: no coupon). It has the columns of
// Redeemed, so that what a cart would cost with the coupon (before the checkout redeems it) and
// what the checkout charges (after) are one computation of the same terms.
func Redeemable(tenant platform.TenantID, code *CouponCode, party int64) runtime.Query {
	return pricingdb.RedeemableQuery(int64(tenant), (*string)(code), party)
}
