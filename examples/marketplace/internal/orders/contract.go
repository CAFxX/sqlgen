package orders

import (
	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders/internal/ordersdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
)

// PlacedOrder is the order the buyer placed under the key, for the module that opens its payment in
// the pipeline of the checkout (a statement after Place sees the order): no row when there is none.
// It carries the tenant predicate itself and is not an access boundary.
//
// Columns:
//
//	order_id    bigint  the order
//	total_minor bigint  what it costs
func PlacedOrder(tenant platform.TenantID, buyer int64, key IdempotencyKey) sqlgen.Query {
	return ordersdb.PlacedOrderQuery(int64(tenant), buyer, key.s)
}

// Demand is a public query contract: what the buyer's open cart asks of inventory, the
// quantity of each (variant, seller) of its listings on sale (sellers.PublishedOffers), added up
// over the listings of a seller that offer one variant. It is the lines inventory.Ops.Reserve
// takes: at most MaxCartLines rows, each (variant, seller) once, each quantity from 1 to
// MaxCartLines * MaxLineQuantity. A listing that is not on sale asks for nothing (the checkout
// refuses it: Unorderable). It carries the tenant predicate itself and is not an access boundary.
//
// Columns:
//
//	variant_id bigint
//	seller_id  bigint
//	quantity   bigint
func Demand(tenant platform.TenantID, buyer int64) sqlgen.Query {
	return ordersdb.DemandQuery(int64(tenant), buyer,
		sellers.PublishedOffers(tenant, sellers.PriceRange{}))
}
