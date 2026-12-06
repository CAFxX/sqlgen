package catalog

import (
	"errors"
	"fmt"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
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
	// BundleCycle: a bundle that would be part of itself, through any number of bundles.
	BundleCycle
	// TooManyContainers: the bundles a write adds components to, with all the bundles that contain
	// them, directly or not, are more than MaxBundleContainers.
	TooManyContainers
	// BundleOverBounds: a bundle that the write changes (the written one or one that contains it)
	// would pass a bound of its expansion (depth, links, or the quantity of a component) that its
	// read applies.
	BundleOverBounds
)

// The labels of the guards of the bundle graph that ImportRelations queues.
const (
	labelReadCommitted = "catalog: bundle graph needs read committed"
	labelContainers    = "catalog: bundle containers"
	labelCycle         = "catalog: bundle cycle"
	labelOverBounds    = "catalog: bundle bounds"
)

// guards says, for every guard of the bundle graph, which Bound it is and its limit.
var guards = map[string]struct {
	bound Bound
	limit int64
	what  string
}{
	labelContainers: {TooManyContainers, MaxBundleContainers, "containing bundles"},
	labelCycle:      {BundleCycle, 0, "a bundle would be part of itself"},
	labelOverBounds: {BundleOverBounds, 0, "a bundle would pass a bound of its expansion"},
}

// IsNotReadCommitted reports whether err is the bundle graph's guard finding the transaction in an
// isolation level other than READ COMMITTED, where its checks could pass against a stale snapshot.
func IsNotReadCommitted(err error) bool {
	var a *runtime.AssertionError
	return errors.As(err, &a) && a.Label == labelReadCommitted
}

// bounds says, for every constraint that enforces a Bound, which one it is and its limit.
var bounds = map[string]struct {
	bound Bound
	limit int64
	what  string
}{
	"product_is_in_too_many_bundles": {TooManyBundles, MaxBundlesPerProduct, "bundles"},
	"product_has_too_many_variants":  {TooManyVariants, MaxVariantsPerProduct, "variants"},
	"product_has_too_many_images":    {TooManyImages, MaxImagesPerProduct, "images"},
	// a product part of itself is the shortest cycle
	"product_relations_no_self_loop": {BundleCycle, 0, "a bundle would be part of itself"},
	"product_has_too_many_attribute_values": {TooManyAttributes, MaxAttributesPerProduct,
		"attribute values"},
}

// BoundError is the error of a write the database refused because it passes a Bound. The error the
// database returned is Unwrap's.
type BoundError struct {
	Bound Bound
	// Limit is the number the write passed (0 for a bound that is not a number).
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
// passing a bound of the catalog (a variant, an image, an attribute value or a bundle membership).
func AsBoundError(err error) (*BoundError, bool) {
	b, ok := bounds[platform.Constraint(err)]
	var a *runtime.AssertionError
	if !ok && errors.As(err, &a) {
		b, ok = guards[a.Label]
	}
	if !ok {
		return nil, false
	}
	return &BoundError{Bound: b.bound, Limit: b.limit, what: b.what, cause: err}, true
}
