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

// EffectivePrices is the price of every live offer (sellers.PublishedOffers) at time at: that of
// the period of the listing's history that contains it. An offer whose history has no such period
// (at is before the write of its first asking price) had no price then, and has no row.
//
// Columns:
//
//	listing_id  bigint  the listing (see sellers.PublishedOffers)
//	seller_id   bigint
//	variant_id  bigint
//	price_minor bigint  in the marketplace's currency, integer minor units
func EffectivePrices(tenant platform.TenantID, at time.Time) runtime.Query {
	return pricingdb.EffectivePricesQuery(sellers.PublishedOffers(tenant, sellers.PriceRange{}),
		int64(tenant), at.UTC())
}

// PricedOffers is EffectivePrices with the best of the promotions that apply by themselves at time
// at (inside their window, of the listing's seller or of the whole marketplace): the one that takes
// the most off the price, the oldest on a tie. A promotion that needs a coupon is not in it: it is
// redeemed (Ops.Redeem, which returns its terms) and applied by the checkout.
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
func PricedOffers(tenant platform.TenantID, at time.Time) runtime.Query {
	return pricingdb.PricedOffersQuery(EffectivePrices(tenant, at), int64(tenant), at.UTC())
}
