package orders

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders/internal/ordersdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/runtime"
)

// Demand is the module's public query contract: what the buyer's open cart asks of inventory, the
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
func Demand(tenant platform.TenantID, buyer int64) runtime.Query {
	return ordersdb.DemandQuery(int64(tenant), buyer,
		sellers.PublishedOffers(tenant, sellers.PriceRange{}))
}
