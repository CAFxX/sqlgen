package catalog

import (
	"fmt"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Bound names a limit of what the catalog stores that the database enforces.
type Bound int

const (
	// BundleCycle: a bundle that contains itself, at any depth.
	BundleCycle Bound = iota + 1
	// BundleTooDeep: more than MaxBundleDepth levels of bundles within bundles.
	BundleTooDeep
	// BundleTooWide: a bundle whose expansion reads more than MaxBundleLinks links.
	BundleTooWide
	// BundleQuantityTooLarge: more than MaxBundleQuantity of one component in a bundle.
	BundleQuantityTooLarge
	// TooManyVariants: more than MaxVariantsPerProduct variants of a product.
	TooManyVariants
	// TooManyImages: more than MaxImagesPerProduct images of a product.
	TooManyImages
	// TooManyAttributes: more than MaxAttributesPerProduct attribute values of a product.
	TooManyAttributes
)

// bounds says, for every constraint that enforces a Bound, which one it is and its limit (0 when it
// has none).
var bounds = map[string]struct {
	bound Bound
	limit int64
	what  string
}{
	"bundles_acyclic":  {BundleCycle, 0, "a bundle cannot contain itself"},
	"bundles_too_deep": {BundleTooDeep, MaxBundleDepth, "levels of bundles"},
	"bundles_too_wide": {BundleTooWide, MaxBundleLinks, "links in a bundle"},
	"bundles_quantity_too_large": {BundleQuantityTooLarge, MaxBundleQuantity,
		"of one component"},
	"product_has_too_many_variants": {TooManyVariants, MaxVariantsPerProduct, "variants"},
	"product_has_too_many_images":   {TooManyImages, MaxImagesPerProduct, "images"},
	"product_has_too_many_attribute_values": {TooManyAttributes, MaxAttributesPerProduct,
		"attribute values"},
}

// BoundError is the error of a write the database refused because it passes a Bound. The error the
// database returned is Unwrap's.
type BoundError struct {
	Bound Bound
	// Limit is the number the write passed; 0 for BundleCycle, which has none.
	Limit int64
	what  string
	cause error
}

func (e *BoundError) Error() string {
	if e.Limit == 0 {
		return "catalog: " + e.what
	}
	return fmt.Sprintf("catalog: more than %d %s", e.Limit, e.what)
}

func (e *BoundError) Unwrap() error { return e.cause }

// AsBoundError returns the BoundError that err is, when it is the database refusing a write for
// passing a bound of the catalog (a bundle relation, a variant, an image or an attribute value).
func AsBoundError(err error) (*BoundError, bool) {
	b, ok := bounds[platform.Constraint(err)]
	if !ok {
		return nil, false
	}
	return &BoundError{Bound: b.bound, Limit: b.limit, what: b.what, cause: err}, true
}
