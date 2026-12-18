package fulfillment

import (
	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment/internal/fulfillmentdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// ReturnedValue is what is to be given back for a received return, for the module that opens its
// refund in the transaction of the receipt (payments.Ops.OpenRefund): no row unless the return is
// received. It carries the tenant predicate itself and is not an access boundary.
//
// Columns:
//
//	tenant_id   bigint
//	order_id    bigint
//	suborder_id bigint
//	total_minor bigint  the money of the returned units, which may be 0
//	public_id   uuid    the return's
func ReturnedValue(tenant platform.TenantID, id platform.PublicID) sqlgen.Query {
	return fulfillmentdb.ReturnedValueQuery(orders.Suborders(), orders.Lines(), int64(tenant), id)
}

// Restocked is the units of a received return that go back on the shelf, as inventory.Ops.Restock
// takes them: at most one row per stock item. It carries the tenant predicate itself.
//
// Columns:
//
//	variant_id bigint
//	seller_id  bigint
//	quantity   bigint
func Restocked(tenant platform.TenantID, id platform.PublicID) sqlgen.Query {
	return fulfillmentdb.RestockedQuery(orders.Suborders(), orders.Lines(), int64(tenant), id)
}
