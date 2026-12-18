package payments

import (
	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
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

// CaptureOf is the fact that a payment's money was taken, for the module that records it
// (ledger.Ops.PostCapture): one row when the payment is captured, none otherwise, so that nothing
// can be recorded of money that was not taken. It carries the tenant predicate itself and is not
// an access boundary.
//
// Columns:
//
//	tenant_id bigint  the marketplace (what a statement joins other modules' rows by)
//	payment   uuid    the payment's public id
//	order_id  bigint  the order it pays for
func CaptureOf(tenant platform.TenantID, payment platform.PublicID) sqlgen.Query {
	return paymentsdb.CaptureOfQuery(int64(tenant), payment)
}

// HolderOf is who the stock of the suborder's order is held for (inventory.Ops.Commit and Release,
// with the suborder's seller): one row, none when there is no such suborder or no payment of it.
// It carries the tenant predicate itself and is not an access boundary.
//
// Columns:
//
//	holder text
func HolderOf(tenant platform.TenantID, suborder platform.PublicID) sqlgen.Query {
	return paymentsdb.HolderOfQuery(orders.SuborderNamed(suborder), int64(tenant))
}

// Holders is who the stock of each suborder's order is held for, at the suborder's seller
// (inventory.Ops.ReleaseHeld), keyed by the suborder: one row per suborder that has a payment. It
// takes its tenant predicate from the statement it is composed into, as orders.Suborders does.
//
// Columns:
//
//	tenant_id bigint
//	key       bigint  the suborder's id
//	seller_id bigint
//	holder    text
func Holders() sqlgen.Query { return paymentsdb.HoldersQuery(orders.Suborders()) }

// RefundedOf is the fact that a refund's money was returned, for the module that records it
// (ledger.Ops.PostRefund): one row when the refund is refunded, none otherwise, as CaptureOf. It
// carries the tenant predicate itself and is not an access boundary.
//
// Columns:
//
//	tenant_id    bigint
//	refund       uuid    the refund's public id
//	suborder_id  bigint  whose money it is
//	amount_minor bigint
//	payment      uuid    the public id of the payment it returns money of
func RefundedOf(tenant platform.TenantID, refund platform.PublicID) sqlgen.Query {
	return paymentsdb.RefundedOfQuery(int64(tenant), refund)
}

// HeldSuborders is the suborders whose money is not settled, for the release of the sellers' money
// (fulfillment.Ops.Release): those with a refund requested, and those with a declined one,
// resolved or not: the buyer may have been paid by hand, and then the seller is not owed the money.
// Of every marketplace the role sees: the consumer correlates on tenant_id.
//
// Columns:
//
//	tenant_id   bigint
//	suborder_id bigint  repeated for a suborder with more than one such refund
func HeldSuborders() sqlgen.Query {
	return paymentsdb.HeldSubordersQuery()
}
