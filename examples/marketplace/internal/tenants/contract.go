package tenants

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants/internal/tenantsdb"
	"github.com/CAFxX/sqlgen/runtime"
)

// PartyDirectory is the module's public query contract: every party of the tenant, for another
// module to compose into its own SQL (it never needs to know how parties are stored).
//
// Columns:
//
//	party_id     bigint  the party's id (the key other modules' foreign keys reference)
//	kind         text    'person' or 'organization'
//	display_name text    the name to show
//
// The query carries the tenant predicate itself. It is not an access boundary: row-level security
// is.
func PartyDirectory(tenant platform.TenantID) runtime.Query {
	return tenantsdb.PartyDirectoryQuery(int64(tenant))
}

// Currency is the currency of the tenant's marketplace, which every amount in it is in: one row.
//
// Columns:
//
//	currency text  the ISO 4217 code (three capital letters)
func Currency(tenant platform.TenantID) runtime.Query {
	return tenantsdb.CurrencyQuery(int64(tenant))
}
