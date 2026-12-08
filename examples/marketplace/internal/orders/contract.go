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

// OfBuyer is the orders the buyer placed, for the module that reads what hangs off an order for
// whoever it belongs to only (payments.Ops.PaymentAmong). It carries the tenant predicate itself.
//
// Columns:
//
//	order_id bigint
func OfBuyer(tenant platform.TenantID, buyer int64) sqlgen.Query {
	return ordersdb.OfBuyerQuery(int64(tenant), buyer)
}

// Suborders is the parts of the orders that one seller ships each, for a statement that joins it to
// a query naming the order (payments.CaptureOf: tenant_id and order_id) or by its own tenant_id,
// which is where its tenant predicate comes from: it takes none, so that such a statement binds the
// tenant once. It is not an access boundary (row-level security is).
//
// Columns:
//
//	tenant_id   bigint
//	order_id    bigint
//	suborder_id bigint
//	seller_id   bigint
//	total_minor bigint  the suborder's total, after discounts
//	public_id   uuid    what the buyer and the seller call it
func Suborders() sqlgen.Query { return ordersdb.AllSubordersQuery() }

// SuborderNamed is the one of Suborders that is called suborder (no row when there is none), with
// the same columns and the same need of a tenant predicate from the statement it is composed into.
func SuborderNamed(suborder platform.PublicID) sqlgen.Query {
	return ordersdb.SuborderNamedQuery(suborder)
}

// Lines is the lines of the orders, for a statement that joins it by its own tenant_id,
// order_id and listing_id (fulfillment's returns), which is where its tenant predicate comes from,
// as with Suborders. A listing is on one line of an order at most.
//
// Columns:
//
//	tenant_id   bigint
//	order_id    bigint  with listing_id, how a line is found (the index is theirs)
//	suborder_id bigint
//	listing_id  bigint  what the buyer and the seller call the line
//	variant_id  bigint
//	seller_id   bigint
//	quantity    int     units bought
//	total_minor bigint  what they cost, after discounts
func Lines() sqlgen.Query { return ordersdb.AllLinesQuery() }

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
