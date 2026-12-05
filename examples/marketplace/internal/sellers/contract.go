package sellers

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers/internal/sellersdb"
	"github.com/CAFxX/sqlgen/runtime"
)

// PublishedOffers is the module's public query contract: the live offers of the marketplace
// (published listings of active sellers), for pricing, inventory and cart to compose.
//
// Columns:
//
//	listing_id   bigint  the listing's id (the key other modules' foreign keys reference)
//	seller_id    bigint
//	variant_id   bigint  the catalog variant on offer
//	seller_sku   text
//	condition    text    'new', 'like_new', 'used' or 'refurbished'
//	price_minor  bigint  the asking price in the marketplace's currency, integer minor units
//	published_at timestamptz
func PublishedOffers(tenant platform.TenantID) runtime.Query {
	return sellersdb.PublishedOffersQuery(int64(tenant))
}
