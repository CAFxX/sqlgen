// Package catalog owns brands, the category tree, products, variants, typed attributes (EAV), the
// product relation graph and product images.
//
// What other modules may use is in this file, filters.go and contract.go: typed operations that
// queue on a shared pipeline (In), the streaming lane (Module) and named queries
// (SellableVariants, VariantProducts, CategorySubtree, Matches). The tables and the generated
// package stay private; the one thing another module's migration may reference is a key table
// (products, variants, categories: see ARCHITECTURE.md).
//
// Composition idioms (the same in every module; ARCHITECTURE.md, "Composition across modules"):
// operations are methods of Ops, a tenant-bound view of a shared pipeline, In(p, tenant).Step(...),
// which queue one typed step and return its future; the orchestrator owns the transaction and steps
// never begin one; a step takes a value from an earlier step as runtime.Arg (future.Arg()) and a
// known value as runtime.Val(v); data of other modules arrives as their public queries, composed
// into this module's SQL, never through their tables.
package catalog

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"iter"
	"slices"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog/internal/catalogdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "catalog", FS: migrations, Dir: "migrations"}
}

// Inputs of the bulk operations (natural keys: slugs and attribute keys, never surrogate ids).
type (
	BrandInput               = catalogdb.BrandInput
	CategoryInput            = catalogdb.CategoryInput
	AttributeDefinitionInput = catalogdb.AttributeDefinitionInput
	AttributeOptionInput     = catalogdb.AttributeOptionInput
	AttributeValueInput      = catalogdb.AttributeValueInput
	ProductInput             = catalogdb.ProductInput
	VariantInput             = catalogdb.VariantInput
	ImageInput               = catalogdb.ImageInput
	RelationInput            = catalogdb.RelationInput
)

// Rows the operations return.
type (
	Brand               = catalogdb.Brand
	Category            = catalogdb.Category
	CategoryNode        = catalogdb.CategoryNode
	CategoryCrumb       = catalogdb.CategoryCrumb
	AttributeDefinition = catalogdb.AttributeDefinition
	AttributeOption     = catalogdb.AttributeOption
	ProductAttribute    = catalogdb.ProductAttribute
	ProductRef          = catalogdb.ProductRef
	ProductDetail       = catalogdb.ProductDetail
	ActivationBlocker   = catalogdb.ActivationBlocker
	Variant             = catalogdb.Variant
	Image               = catalogdb.Image
	Related             = catalogdb.Related
	Reachable           = catalogdb.Reachable
	BundleComponent     = catalogdb.BundleComponent
	ProductExport       = catalogdb.ProductExport
	AttributeFacetRow   = catalogdb.AttributeFacetRow
	BrandCount          = catalogdb.BrandCount
	CategoryCount       = catalogdb.CategoryCount
	Swatch              = catalogdb.Swatch
)

// Attribute value types.
const (
	TypeText    = "text"
	TypeInteger = "integer"
	TypeDecimal = "decimal"
	TypeBoolean = "boolean"
	TypeEnum    = "enum"
)

// Relation kinds between products. CompatibleWith and SubstituteFor are symmetric; for the others
// "A <relation> B" reads from A to B (A is an accessory to B, A is a component of the bundle B).
const (
	CompatibleWith = "compatible_with"
	ReplacementFor = "replacement_for"
	AccessoryTo    = "accessory_to"
	SubstituteFor  = "substitute_for"
	PartOfBundle   = "part_of_bundle"
)

// Violations of the catalog's invariants, as constraint names (see platform.Constraint).
const (
	ConstraintCategoryCycle = "categories_acyclic"
	ConstraintValueApplies  = "product_attribute_values_applies"
)

// IsCategoryCycle reports whether err is the database rejecting a move that would make the category
// tree cyclic.
func IsCategoryCycle(err error) bool { return platform.Constraint(err) == ConstraintCategoryCycle }

// The size of a product. The pages list every variant, image and attribute value of a product, so
// the database refuses a product with more than these (the CHECK constraints of product_sizes hold
// the same numbers; TestProductSizeIsBounded pins both).
const (
	MaxVariantsPerProduct   = 100
	MaxImagesPerProduct     = 20
	MaxAttributesPerProduct = 50
	// MaxBundlesPerProduct: the bundles a product may be part of.
	MaxBundlesPerProduct = 50
)

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *catalogdb.Pipeline
	tenant int64
}

// In returns the catalog's operations on p for the tenant.
func In(p *runtime.Pipeline, tenant platform.TenantID) Ops {
	return Ops{catalogdb.WrapPipeline(p), int64(tenant)}
}

func (o Ops) UpsertBrands(brands []BrandInput) *runtime.ExecFuture {
	return o.pl.UpsertBrands(o.tenant, brands)
}
func (o Ops) Brands() *runtime.SliceFuture[Brand] { return o.pl.ListBrands(o.tenant) }

// UpsertCategories writes categories. A parent is named by slug and must already exist: write one
// level per call, parents first, and assert the row count (a child whose parent is missing is
// skipped).
func (o Ops) UpsertCategories(categories []CategoryInput) *runtime.ExecFuture {
	return o.pl.UpsertCategories(o.tenant, categories)
}

func (o Ops) CategoryBySlug(slug string) *runtime.RowFuture[Category] {
	return o.pl.GetCategoryBySlug(o.tenant, slug)
}

// MoveCategory re-parents a category (nil makes it a root). The database refuses a move under its
// own subtree: IsCategoryCycle recognises that error.
func (o Ops) MoveCategory(id int64, newParent *int64) *runtime.ExecFuture {
	return o.pl.MoveCategory(newParent, o.tenant, id)
}

// CategoryID resolves a category's public id, for the steps that take the internal one.
func (o Ops) CategoryID(public platform.PublicID) *runtime.RowFuture[int64] {
	return o.pl.CategoryID(o.tenant, public)
}

// Children lists the direct children of a category (nil lists the roots).
func (o Ops) Children(parent *platform.PublicID) *runtime.SliceFuture[Category] {
	return o.pl.ChildCategories(o.tenant, parent)
}

// Tree lists a category and everything below it, depth first.
func (o Ops) Tree(root int64) *runtime.SliceFuture[CategoryNode] {
	return o.pl.CategoryTree(o.tenant, root)
}

// Breadcrumb lists the path from the root down to a category.
func (o Ops) Breadcrumb(category runtime.Arg[int64]) *runtime.SliceFuture[CategoryCrumb] {
	return o.pl.CategoryAncestors(o.tenant, category)
}

func (o Ops) UpsertAttributeDefinitions(defs []AttributeDefinitionInput) *runtime.ExecFuture {
	return o.pl.UpsertAttributeDefinitions(o.tenant, defs)
}

func (o Ops) UpsertAttributeOptions(options []AttributeOptionInput) *runtime.ExecFuture {
	return o.pl.UpsertAttributeOptions(o.tenant, options)
}

// ApplicableAttributes lists the attributes a product of the category has (its own and its
// ancestors').
func (o Ops) ApplicableAttributes(category int64) *runtime.SliceFuture[AttributeDefinition] {
	return o.pl.ApplicableAttributes(o.tenant, category)
}

// ApplicableOptions lists the enum options of those attributes.
func (o Ops) ApplicableOptions(category int64) *runtime.SliceFuture[AttributeOption] {
	return o.pl.ApplicableAttributeOptions(o.tenant, category)
}

// SetAttributes writes typed attribute values by natural key. A value whose product or attribute
// does not exist is skipped (assert the row count when that matters); one of the wrong type, for
// the wrong category or with an unknown enum option is rejected by the database.
func (o Ops) SetAttributes(values []AttributeValueInput) *runtime.ExecFuture {
	return o.pl.SetProductAttributes(values, o.tenant)
}

// The reads of one product take its id as runtime.Arg: from ActiveProductID of the same pipeline
// (a product page named by its public id is still one round trip) or runtime.Val.

// ActiveProductID resolves the public id of a product that is on sale.
func (o Ops) ActiveProductID(public platform.PublicID) *runtime.RowFuture[int64] {
	return o.pl.ActiveProductID(o.tenant, public)
}

// CategoryOf is the id of a product's category.
func (o Ops) CategoryOf(product runtime.Arg[int64]) *runtime.RowFuture[int64] {
	return o.pl.ProductCategoryID(o.tenant, product)
}

// Attributes lists a product's typed attribute values.
func (o Ops) Attributes(product runtime.Arg[int64]) *runtime.SliceFuture[ProductAttribute] {
	return o.pl.ProductAttributes(o.tenant, product)
}

// ImportProducts upserts products by slug and returns their ids.
func (o Ops) ImportProducts(products []ProductInput) *runtime.SliceFuture[ProductRef] {
	return o.pl.ImportProducts(o.tenant, products)
}

// Product reads a product in any state.
func (o Ops) Product(id runtime.Arg[int64]) *runtime.RowFuture[ProductDetail] {
	return o.pl.GetProduct(o.tenant, id)
}

func (o Ops) MergeMetadata(id int64, patch []byte) *runtime.ExecFuture {
	return o.pl.MergeProductMetadata(patch, o.tenant, id)
}

func (o Ops) Retire(id int64) *runtime.ExecFuture { return o.pl.RetireProduct(o.tenant, id) }

func (o Ops) ImportVariants(variants []VariantInput) *runtime.ExecFuture {
	return o.pl.ImportVariants(variants, o.tenant)
}

func (o Ops) Variants(product runtime.Arg[int64]) *runtime.SliceFuture[Variant] {
	return o.pl.ListVariants(o.tenant, product)
}

func (o Ops) ImportImages(images []ImageInput) *runtime.ExecFuture {
	return o.pl.ImportImages(images, o.tenant)
}

func (o Ops) Images(product runtime.Arg[int64]) *runtime.SliceFuture[Image] {
	return o.pl.ListImages(o.tenant, product)
}

// ActivateProducts publishes the drafts among ids that have a variant and every required attribute,
// and returns the ids that went live.
func (o Ops) ActivateProducts(ids []int64) *runtime.SliceFuture[int64] {
	return o.pl.ActivateProducts(o.tenant, ids)
}

// Activation is the outcome of Activate, readable after the pipeline ran.
type Activation struct {
	live     *runtime.SliceFuture[int64]
	blockers *runtime.SliceFuture[ActivationBlocker]
}

// Result reports whether the draft went live and, when it did not, what is missing.
func (a *Activation) Result() (activated bool, blockers []ActivationBlocker, err error) {
	ids, err := a.live.Get()
	if err != nil {
		return false, nil, err
	}
	if len(ids) == 1 {
		return true, nil, nil
	}
	blockers, err = a.blockers.Get()
	return false, blockers, err
}

// Activate publishes one draft product. When it cannot go live the reasons are read in the same
// pipeline, and only then (a data-dependent If: still one round trip).
func (o Ops) Activate(id int64) *Activation {
	a := &Activation{live: o.pl.ActivateProducts(o.tenant, []int64{id})}
	o.pl.If(a.live.NotFound(), func(pl *catalogdb.Pipeline) {
		a.blockers = pl.ActivationBlockers(o.tenant, id)
	})
	return a
}

// RelationPartOfBundle is the relation of a component to the bundle it is part of.
const RelationPartOfBundle = "part_of_bundle"

// ImportRelations writes product relations by slug; symmetric kinds are stored once, whichever way
// they are given. Edges that make a product part of a bundle are written behind the guards of the
// bundle graph: the pipeline fails, and rolls back, when they close a cycle (BundleCycle), when a
// bundle that contains them would no longer read within the bounds of its expansion
// (BundleOverBounds), when the bundles written to and those that contain them are more than
// MaxBundleContainers (TooManyContainers) or a product is part of more than MaxBundlesPerProduct
// bundles (TooManyBundles); AsBoundError tells them apart. At most MaxBundleEdgesPerImport such
// edges go in one call.
func (o Ops) ImportRelations(relations []RelationInput) (*runtime.ExecFuture, error) {
	var bundles []string
	for _, r := range relations {
		if r.Relation == RelationPartOfBundle {
			bundles = append(bundles, r.ToSlug)
		}
	}
	if len(bundles) > MaxBundleEdgesPerImport {
		return nil, fmt.Errorf("catalog: %d bundle edges in one import (at most %d)", len(bundles),
			MaxBundleEdgesPerImport)
	}
	if len(bundles) == 0 {
		return o.pl.ImportRelations(relations, o.tenant), nil
	}
	o.pl.NeedsReadCommitted().AssertRows(0).Label(labelReadCommitted)
	o.pl.LockBundleGraph(o.tenant)
	written := o.pl.ImportRelations(relations, o.tenant)
	slices.Sort(bundles)
	bundles = slices.Compact(bundles)
	o.pl.BundleContainers(o.tenant, bundles, MaxBundleContainers).AssertRows(0).Label(
		labelContainers)
	o.pl.BundleCycle(o.tenant, bundles, int64(MaxBundleContainers+1)*int64(len(bundles))).
		AssertRows(0).Label(labelCycle)
	o.pl.BundleOverBounds(o.tenant, bundles, MaxBundleContainers+1, MaxBundleLinks, MaxBundleDepth,
		MaxBundleQuantity).AssertRows(0).Label(labelOverBounds)
	return written, nil
}

// MaxRelated bounds what Related and RelatedForSale list.
const MaxRelated = 100

// Related lists the direct neighbours of a product over the given relation kinds.
func (o Ops) Related(product runtime.Arg[int64],
	relations ...string) *runtime.SliceFuture[Related] {
	return o.pl.RelatedProducts(product, o.tenant, relations, MaxRelated)
}

// RelatedForSale is Related, keeping only the neighbours that are on sale.
func (o Ops) RelatedForSale(product runtime.Arg[int64],
	relations ...string) *runtime.SliceFuture[Related] {
	return o.pl.RelatedProducts(product, o.tenant, relations, MaxRelated, catalogdb.ActiveOnly())
}

// MaxNeighbourhoodDepth bounds Neighbourhood: the walk enumerates paths, which grows quickly on a
// dense graph.
const MaxNeighbourhoodDepth = 6

// Neighbourhood lists every product reachable from root over the given relation kinds within
// maxDepth hops (at most MaxNeighbourhoodDepth).
func (o Ops) Neighbourhood(root int64, maxDepth int32,
	relations ...string) *runtime.SliceFuture[Reachable] {
	return o.pl.ProductNeighbourhood(root, o.tenant, relations,
		min(maxDepth, MaxNeighbourhoodDepth))
}

// Bounds of the expansion of a bundle into its components. The contents of a bundle past any of
// them are not listed: the read says so (BundleContents.OverBounds) instead, and the write of
// the edges that would pass one is refused (ImportRelations).
const (
	MaxBundleDepth = 32 // levels of bundles within bundles; a cycle passes every depth
	// MaxBundleLinks bounds the component links read, a link counting once per level it is
	// reached at.
	MaxBundleLinks    = 1000
	MaxBundleQuantity = 1_000_000_000_000 // of one component
	// MaxBundleContainers bounds the bundles that a write of components changes: the bundles it
	// adds to and all that contain them, directly or not. The checks of a write walk them all.
	MaxBundleContainers = 200
	// MaxBundleEdgesPerImport bounds the edges of bundles one ImportRelations call writes.
	MaxBundleEdgesPerImport = 200
)

// BundleContents is what a bundle is made of.
type BundleContents struct {
	// Components are the leaf components with their total quantities. Every one is listed, being
	// part of what the bundle is, but named only as far as shoppers may know it: ProductPublicID
	// and Slug are set for one on sale, Title for one that is or was.
	Components []BundleComponent
	// OverBounds says that the bundle passes a bound of the expansion, so that nothing is listed.
	OverBounds bool
}

// Contents is the pending outcome of BundleComponents, readable after the pipeline ran.
type Contents struct {
	rows *runtime.SliceFuture[BundleComponent]
}

// Get returns the contents; those of a product that is no bundle are empty.
func (c Contents) Get() (BundleContents, error) {
	rows, err := c.rows.Get()
	if err != nil {
		return BundleContents{}, err
	}
	if len(rows) == 1 && rows[0].OverBounds {
		return BundleContents{OverBounds: true}, nil
	}
	return BundleContents{Components: rows}, nil
}

// BundleComponents explodes a bundle into its leaf components.
func (o Ops) BundleComponents(bundle runtime.Arg[int64]) Contents {
	return Contents{o.pl.BundleComponents(o.tenant, bundle, MaxBundleLinks, MaxBundleDepth,
		MaxBundleQuantity)}
}

// The facets count over a scope: a query of product ids (column product_id), typically the matches
// of every filter of a search but the facet's own.

// AttributeFacet counts the values of the filterable attributes among the scope's products,
// leaving out the attributes named by except.
func (o Ops) AttributeFacet(scope runtime.Query,
	except ...string) *runtime.SliceFuture[AttributeFacetRow] {
	if len(except) == 0 {
		return o.pl.AttributeFacet(scope, o.tenant)
	}
	return o.pl.AttributeFacet(scope, o.tenant, catalogdb.ExceptKeys(except))
}

// AttributeFacetOf is the facet of one attribute.
func (o Ops) AttributeFacetOf(scope runtime.Query,
	key string) *runtime.SliceFuture[AttributeFacetRow] {
	return o.pl.AttributeFacet(scope, o.tenant, catalogdb.OnlyKey(key))
}

// BrandFacet counts the scope's products per brand, the largest first, at most limit brands. The
// selected brands (slugs) come before the others and are listed even when they count nothing.
func (o Ops) BrandFacet(scope runtime.Query, limit int,
	selected ...string) *runtime.SliceFuture[BrandCount] {
	if len(selected) == 0 {
		return o.pl.BrandFacet(scope, o.tenant, int64(limit))
	}
	return o.pl.BrandFacet(scope, o.tenant, int64(limit), catalogdb.Selected(selected))
}

// CategoryFacet counts the scope's products under each child of parent (each root when nil).
func (o Ops) CategoryFacet(parent *platform.PublicID,
	scope runtime.Query) *runtime.SliceFuture[CategoryCount] {
	return o.pl.CategoryFacet(o.tenant, parent, scope)
}

// Swatches lists the colors each product of the scope comes in.
func (o Ops) Swatches(scope runtime.Query) *runtime.SliceFuture[Swatch] {
	return o.pl.Swatches(scope, o.tenant)
}

// Module is the catalog's non-pipeline lane: streaming, which cannot be a pipeline future.
type Module struct{ q *catalogdb.Queries }

// New returns the catalog module for a pool.
func New(db *sql.DB, opts ...runtime.CacheOption) *Module {
	return &Module{catalogdb.New(db, opts...)}
}

func (m *Module) Close() error { return m.q.Close() }

// ExportProducts streams every product of the tenant, one row at a time, in constant memory. tx
// must come from platform.DB.ReadTx (it carries the tenant context).
func (m *Module) ExportProducts(ctx context.Context, tx *sql.Tx,
	tenant platform.TenantID) iter.Seq2[ProductExport, error] {
	return func(yield func(ProductExport, error) bool) {
		txq := m.q.WithTx(tx)
		defer txq.Close()
		for row, err := range txq.ExportProductsSeq(ctx, int64(tenant)) {
			if !yield(row, err) || err != nil {
				return
			}
		}
	}
}
