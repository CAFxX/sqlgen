package catalog

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog/internal/catalogdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

// The catalog's public query contracts. Each returns a runtime.Query that another module composes
// into its own SQL (a CTE or a derived table) without knowing how the catalog stores anything. A
// query carries the tenant predicate itself; it is not an access boundary (row-level security is),
// and its columns are a documented contract that the catalog's tests pin.

// VariantCards is the listing card: one row per variant of an ACTIVE product.
//
// Columns:
//
//	variant_id    bigint  the variant's id (the key a listing references)
//	sku           text    the catalog SKU of the variant
//	color         text    NULL when the variant has none
//	size          text    NULL when the variant has none
//	product_id    bigint
//	product_slug  text
//	title         text    the product's title
//	brand_name    text    NULL for an unbranded product
//	category_id   bigint  the product's category
//	category_name text
//	image_url     text    the primary image; NULL when the product has none
func VariantCards(tenant platform.TenantID) runtime.Query {
	return catalogdb.VariantCardsQuery(int64(tenant))
}

// CategorySubtree is a category and every category below it.
//
// Columns:
//
//	category_id bigint
//	depth       int     0 for the root of the subtree
func CategorySubtree(tenant platform.TenantID, root int64) runtime.Query {
	return catalogdb.CategorySubtreeQuery(int64(tenant), root)
}
