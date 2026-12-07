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
	// BundleCycle: a bundle that would be part of itself, through any number of bundles.
	BundleCycle
	// TooManyContainers: the bundles a write adds components to, with all the bundles that contain
	// them, directly or not, are more than MaxBundleContainers.
	TooManyContainers
	// BundleOverBounds: a bundle that the write changes (the written one or one that contains it)
	// would pass a bound of its expansion (depth, links, or the quantity of a component) that its
	// read applies.
	BundleOverBounds
	// TooManyLinksToCheck: the checks of the write would read more than MaxBundleWalkLinks
	// component links of the bundles it changes.
	TooManyLinksToCheck
	// VariantOptionsTaken: another variant of the product has the same colour and size.
	VariantOptionsTaken
	// SecondPrimaryImage: another image of the product is its primary one.
	SecondPrimaryImage
)

// guards says, for every guard of the bundle graph, which Bound it is and its limit.
var guards = map[Rule]struct {
	bound Bound
	limit int64
	what  string
}{
	RuleBundleContainers:    {TooManyContainers, MaxBundleContainers, "containing bundles"},
	RuleBundlesAcyclic:      {BundleCycle, 0, "a bundle would be part of itself"},
	RuleBundlesWithinBounds: {BundleOverBounds, 0, "a bundle would pass a bound of its expansion"},
	RuleBundleWalkBudget: {TooManyLinksToCheck, MaxBundleWalkLinks,
		"component links to check under the bundles the write changes"},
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
	"variants_one_per_options": {VariantOptionsTaken, 0,
		"another variant of the product has the same colour and size"},
	"product_images_one_primary": {SecondPrimaryImage, 0,
		"another image of the product is its primary one"},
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
	if !ok {
		b, ok = guards[Violated(err)]
	}
	if !ok {
		return nil, false
	}
	return &BoundError{Bound: b.bound, Limit: b.limit, what: b.what, cause: err}, true
}
