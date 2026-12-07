package inventory

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory/internal/inventorydb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

// Availability is the public query contract of inventory: the stock of every (variant, seller), for
// carts, product pages and search to compose. It carries the tenant predicate itself (it is not an
// access boundary: row-level security is) and its columns are a documented contract that
// inventory's tests pin. A statement that composes it names the variants it wants.
//
// Columns:
//
//	stock_item_id   bigint  the stock item
//	variant_id      bigint  the variant (catalog)
//	seller_id       bigint  the seller, whose one fulfillment location holds the stock
//	on_hand         bigint  units on the shelf
//	reserved        bigint  units promised to holders and not shipped
//	backorder_limit bigint  how far past the shelf units may be promised
//	available       bigint  units on the shelf and not promised: max(on_hand - reserved, 0)
//	promisable      bigint  units that can still be promised: on_hand + backorder_limit - reserved
func Availability(tenant platform.TenantID) runtime.Query {
	return inventorydb.AvailabilityQuery(int64(tenant))
}

// Holding is what the holder holds: its active reservations, one row per stock item (a holder
// holds an item once), for the use case that reserved to check that what it is about to sell is
// held (a statement later in the pipeline of the reservation sees it).
//
// Columns:
//
//	variant_id bigint  the variant (catalog)
//	seller_id  bigint  the seller
//	quantity   bigint  the units held
func Holding(tenant platform.TenantID, holder Holder) runtime.Query {
	return inventorydb.HoldingQuery(int64(tenant), string(holder))
}

// Consistent reports whether the ledger, the reservations and the balance of the stock item agree:
// the shelf and the promise equal the sums of the ledger's deltas, and the promise equals the
// quantity of the active reservations.
func Consistent(r Reconciliation) bool {
	return r.OnHand == r.LedgerOnHand && r.Reserved == r.LedgerReserved &&
		r.Reserved == r.ActiveQuantity
}
