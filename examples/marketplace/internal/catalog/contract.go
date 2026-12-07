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

// SellableVariants is what may be offered for sale: one row per variant of an ACTIVE product.
//
// Columns:
//
//	variant_id        bigint  the variant's id (the key a listing references)
//	variant_public_id uuid    the variant's name outside the application
//	sku               text    the catalog SKU of the variant
//	product_id        bigint
//	title             text    the product's title, then the variant's colour and size in
//	                          parentheses when it has them: what a cart or an order line shows
func SellableVariants(tenant platform.TenantID) runtime.Query {
	return catalogdb.SellableVariantsQuery(int64(tenant))
}

// VariantProducts maps every variant to its product, whatever the product's state: for a query that
// has chosen its products already (see Matches) and needs what refers to their variants. It has no
// join, which the planner of a statement composing it several times notices.
//
// Columns:
//
//	variant_id bigint
//	product_id bigint
func VariantProducts(tenant platform.TenantID) runtime.Query {
	return catalogdb.VariantProductsQuery(int64(tenant))
}

// CategorySubtree is a category and every category below it; empty when the marketplace has no such
// category.
//
// Columns:
//
//	category_id bigint
func CategorySubtree(tenant platform.TenantID, root platform.PublicID) runtime.Query {
	return catalogdb.CategorySubtreeQuery(int64(tenant), root)
}

// MatchFilter is what a shopper may require of a product; the zero value matches every active
// product. The caller bounds Text and Brands.
type MatchFilter struct {
	Text       string             // web-search syntax over title and description; also ranks
	Category   *platform.PublicID // the category and everything below it
	Brands     []string           // brand slugs; any of them
	Attributes AttributeFilters   // all of them
}

// Matches is the active products that satisfy the filter, one row each.
//
// Columns:
//
//	product_id        bigint
//	product_public_id uuid
//	slug              text
//	title             text
//	category_name     text
//	brand_name        text         NULL for an unbranded product
//	image_url         text         the primary image; NULL when the product has none
//	rank              float8       relevance to Text; 0 without Text
//	created_at        timestamptz
func Matches(tenant platform.TenantID, f MatchFilter) runtime.Query {
	var buf [4]catalogdb.ProductMatchesOption
	opts := buf[:0]
	if f.Text != "" {
		opts = append(opts, catalogdb.MatchingText())
	}
	if f.Category != nil {
		opts = append(opts, catalogdb.InCategories(CategorySubtree(tenant, *f.Category)))
	}
	if len(f.Brands) > 0 {
		opts = append(opts, catalogdb.OfBrands(f.Brands))
	}
	if len(f.Attributes.list) > 0 {
		opts = append(opts, catalogdb.WithAttributes(f.Attributes.query(tenant)))
	}
	return catalogdb.ProductMatchesQuery(f.Text, int64(tenant), opts...)
}
