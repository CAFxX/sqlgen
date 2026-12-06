package catalog

import (
	"fmt"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Bound names a limit of what the catalog stores that the database enforces.
type Bound int

const (
	// TooManyVariants: more than MaxVariantsPerProduct variants of a product.
	TooManyVariants Bound = iota + 1
	// TooManyImages: more than MaxImagesPerProduct images of a product.
	TooManyImages
	// TooManyAttributes: more than MaxAttributesPerProduct attribute values of a product.
	TooManyAttributes
	// TooManyBundles: a product that is part of more than MaxBundlesPerProduct bundles.
	TooManyBundles
)

// bounds says, for every constraint that enforces a Bound, which one it is and its limit.
var bounds = map[string]struct {
	bound Bound
	limit int64
	what  string
}{
	"product_is_in_too_many_bundles": {TooManyBundles, MaxBundlesPerProduct, "bundles"},
	"product_has_too_many_variants":  {TooManyVariants, MaxVariantsPerProduct, "variants"},
	"product_has_too_many_images":    {TooManyImages, MaxImagesPerProduct, "images"},
	"product_has_too_many_attribute_values": {TooManyAttributes, MaxAttributesPerProduct,
		"attribute values"},
}

// BoundError is the error of a write the database refused because it passes a Bound. The error the
// database returned is Unwrap's.
type BoundError struct {
	Bound Bound
	// Limit is the number the write passed.
	Limit int64
	what  string
	cause error
}

func (e *BoundError) Error() string {
	return fmt.Sprintf("catalog: more than %d %s", e.Limit, e.what)
}

func (e *BoundError) Unwrap() error { return e.cause }

// AsBoundError returns the BoundError that err is, when it is the database refusing a write for
// passing a bound of the catalog (a variant, an image, an attribute value or a bundle membership).
func AsBoundError(err error) (*BoundError, bool) {
	b, ok := bounds[platform.Constraint(err)]
	if !ok {
		return nil, false
	}
	return &BoundError{Bound: b.bound, Limit: b.limit, what: b.what, cause: err}, true
}
