package sellers

import (
	"errors"
	"fmt"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers/internal/sellersdb"
	"github.com/CAFxX/sqlgen/runtime"
)

// ErrBadPriceRange is the error of a price range NewPriceRange refuses.
var ErrBadPriceRange = errors.New("bad price range")

// PriceRange restricts offers by asking price, in integer minor units; the zero value is every
// price.
type PriceRange struct{ min, max *int64 }

// NewPriceRange is the range [min, max]; either bound may be nil.
func NewPriceRange(min, max *int64) (PriceRange, error) {
	var r PriceRange
	for _, b := range []struct {
		from *int64
		to   **int64
	}{{min, &r.min}, {max, &r.max}} {
		if b.from == nil {
			continue
		}
		if *b.from < 0 {
			return PriceRange{}, fmt.Errorf("%w: negative price %d", ErrBadPriceRange, *b.from)
		}
		v := *b.from
		*b.to = &v
	}
	if min != nil && max != nil && *min > *max {
		return PriceRange{}, fmt.Errorf("%w: %d is above %d", ErrBadPriceRange, *min, *max)
	}
	return r, nil
}

// PublishedOffers is the module's public query contract: the live offers of the marketplace
// (published listings of active sellers) within a price range, for search, pricing, inventory and
// cart to compose.
//
// Columns:
//
//	listing_id        bigint  the listing's id (the key other modules' foreign keys reference)
//	listing_public_id uuid    the listing's name outside the application
//	seller_id         bigint
//	seller_public_id  uuid
//	seller_party_id   bigint  the party that sells (see tenants.PartyDirectory)
//	variant_id        bigint  the catalog variant on offer
//	seller_sku        text
//	condition         text    'new', 'like_new', 'used' or 'refurbished'
//	price_minor       bigint  the asking price in the marketplace's currency, integer minor units
//	published_at      timestamptz
func PublishedOffers(tenant platform.TenantID, price PriceRange) runtime.Query {
	var buf [2]sellersdb.PublishedOffersOption
	opts := buf[:0]
	if price.min != nil {
		opts = append(opts, sellersdb.PricedFrom(*price.min))
	}
	if price.max != nil {
		opts = append(opts, sellersdb.PricedTo(*price.max))
	}
	return sellersdb.PublishedOffersQuery(int64(tenant), opts...)
}
