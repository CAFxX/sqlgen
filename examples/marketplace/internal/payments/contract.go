package payments

import (
	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/internal/paymentsdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// CheckoutOf is the module's public query contract: what the payment pays for, by the names the
// other modules know it by, so that the end of a payment can conclude the order and give back its
// stock and coupon in the pipeline that records it, without reading them first. One row, or none
// when there is no such payment. It carries the tenant predicate itself and is not an access
// boundary.
//
// Columns:
//
//	order_id  bigint  the order (orders.Ops.Conclude, Items)
//	holder    text    who its stock is held for (inventory.Ops.Release)
//	reference text    what its coupon was redeemed for (pricing.Ops.Unredeem)
func CheckoutOf(tenant platform.TenantID, payment platform.PublicID) sqlgen.Query {
	return paymentsdb.CheckoutOfQuery(int64(tenant), payment)
}
