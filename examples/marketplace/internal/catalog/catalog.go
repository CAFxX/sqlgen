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
	"cmp"
	"context"
	"database/sql"
	"embed"
	"fmt"
	"iter"
	"slices"
	"strings"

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

// Rule is an invariant of the category tree or of the bundle graph that no constraint states: the
// module's operations keep it, and refuse (with an error that Violated recognises) a write that
// would break it.
type Rule string

const (
	// RuleAcyclic: a category is never its own ancestor.
	RuleAcyclic Rule = "category tree stays acyclic"
	// RuleValuesApply: an attribute value belongs to a product of the attribute's category or of a
	// category below it.
	RuleValuesApply Rule = "attribute values apply to their product's category"
	// RuleReadCommitted: the writes that depend on the category tree or on the bundle graph run
	// READ COMMITTED, the only isolation level at which they see the changes of the writer they
	// waited for.
	RuleReadCommitted Rule = "tree-dependent writes run read committed"
	// RuleBundlesAcyclic: a bundle is never part of itself, through any number of bundles.
	RuleBundlesAcyclic Rule = "bundles are not part of themselves"
	// RuleBundlesWithinBounds: every bundle expands within the bounds its read applies.
	RuleBundlesWithinBounds Rule = "bundles expand within their bounds"
	// RuleBundleContainers: the bundles a write adds to, and those that contain them, are at most
	// MaxBundleContainers.
	RuleBundleContainers Rule = "bundles have a bounded number of containers"
	// RuleBundleWalkBudget: the bundles a write changes, and every product they are made of, have
	// at most MaxBundleWalkLinks component links.
	RuleBundleWalkBudget Rule = "bundle writes check a bounded number of links"
)

var rules = []Rule{RuleAcyclic, RuleValuesApply, RuleReadCommitted, RuleBundlesAcyclic,
	RuleBundlesWithinBounds, RuleBundleContainers, RuleBundleWalkBudget}

// Violated returns the rule whose guard failed the pipeline with err ("" when none did). The
// transaction was rolled back.
func Violated(err error) Rule {
	if r := Rule(platform.AssertionLabel(err)); slices.Contains(rules, r) {
		return r
	}
	return ""
}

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

// guardTree queues what a write that changes the category tree (exclusive) or depends on it
// (shared) needs first: the tenant's tree lock, once the transaction is known to be READ COMMITTED.
// The lock is held until the transaction ends, so that a guard queued after it checks a tree that
// no concurrent write is about to change.
func (o Ops) guardTree(exclusive bool) {
	platform.RequireReadCommitted(o.pl.Runtime(), string(RuleReadCommitted))
	if exclusive {
		o.pl.LockCategoryTree(o.tenant)
		return
	}
	o.pl.ShareCategoryTree(o.tenant)
}

// guardValues queues the check that no value of the scope's products is stranded: run after the
// write that could have stranded one, it fails the pipeline, which rolls the write back.
func (o Ops) guardValues(scope runtime.Query) {
	o.pl.StrandedValues(scope, o.tenant).AssertRows(0).Label(string(RuleValuesApply))
}

// MoveCategory re-parents a category (nil makes it a root); the pipeline fails when the category
// does not exist. A move under the category's own subtree fails it with RuleAcyclic, and one that
// would leave a product of the subtree with attribute values that no longer apply, with
// RuleValuesApply (Violated tells them apart).
func (o Ops) MoveCategory(id int64, newParent *int64) *runtime.ExecFuture {
	o.guardTree(true)
	if newParent != nil {
		o.pl.MoveMakesCycle(id, catalogdb.CategoryLineageQuery(int64(o.tenant), *newParent)).
			AssertRows(0).Label(string(RuleAcyclic))
	}
	moved := o.pl.MoveCategory(newParent, o.tenant, id).AssertFound().Label("move category")
	o.guardValues(catalogdb.ProductsUnderQuery(int64(o.tenant), id))
	return moved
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
	return o.pl.ApplicableAttributes(o.tenant, catalogdb.CategoryLineageQuery(int64(o.tenant),
		category))
}

// ApplicableOptions lists the enum options of those attributes.
func (o Ops) ApplicableOptions(category int64) *runtime.SliceFuture[AttributeOption] {
	return o.pl.ApplicableAttributeOptions(o.tenant, catalogdb.CategoryLineageQuery(
		int64(o.tenant), category))
}

// SetAttributes writes typed attribute values by natural key and returns the product of each value
// written. A value whose product or attribute does not exist is skipped (assert the row count when
// that matters); one of the wrong type or with an unknown enum option is rejected by the database,
// and one for the wrong category fails the pipeline with RuleValuesApply.
func (o Ops) SetAttributes(values []AttributeValueInput) *runtime.SliceFuture[int64] {
	if len(values) == 0 {
		return o.pl.SetProductAttributes(values, o.tenant)
	}
	o.guardTree(false)
	written := o.pl.SetProductAttributes(values, o.tenant)
	o.guardValues(namedProducts(o.tenant, values, func(v AttributeValueInput) string {
		return v.ProductSlug
	}))
	return written
}

// namedProducts is the scope of the products the items name by slug, each once. The check over it
// is one statement, so the number of products is bounded by what a statement binds
// (runtime.ErrCollectionTooLarge past it): write fewer in one call.
func namedProducts[T any](tenant int64, items []T, slug func(T) string) runtime.Query {
	return catalogdb.ProductsNamedQuery(tenant, productSlugs(items, slug))
}

// productSlugs is the slugs the items name, each once, sorted.
func productSlugs[T any](items []T, slug func(T) string) []string {
	slugs := make([]string, len(items))
	for i, it := range items {
		slugs[i] = slug(it)
	}
	slices.Sort(slugs)
	return slices.Compact(slugs)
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

// ImportProducts upserts products by slug and returns their ids. A product that changes category
// must keep every attribute value applicable, or the pipeline fails with RuleValuesApply. It holds
// the products until the transaction ends, as the writes of their children do.
func (o Ops) ImportProducts(products []ProductInput) *runtime.SliceFuture[ProductRef] {
	if len(products) == 0 {
		return o.pl.ImportProducts(o.tenant, products)
	}
	o.guardTree(false)
	slugs := productSlugs(products, func(p ProductInput) string { return p.Slug })
	o.pl.LockProducts(o.tenant, slugs)
	imported := o.pl.ImportProducts(o.tenant, products)
	o.guardValues(catalogdb.ProductsNamedQuery(int64(o.tenant), slugs))
	return imported
}

// Product reads a product in any state.
func (o Ops) Product(id runtime.Arg[int64]) *runtime.RowFuture[ProductDetail] {
	return o.pl.GetProduct(o.tenant, id)
}

func (o Ops) MergeMetadata(id int64, patch []byte) *runtime.ExecFuture {
	return o.pl.MergeProductMetadata(patch, o.tenant, id)
}

func (o Ops) Retire(id int64) *runtime.ExecFuture { return o.pl.RetireProduct(o.tenant, id) }

// ImportVariants upserts variants by SKU and returns the product of each one written (a SKU whose
// product does not exist is skipped). It holds the products until the transaction ends, so that
// the writes of one product's children take turns. A variant with the colour and size of another
// of its product fails the pipeline with VariantOptionsTaken (AsBoundError).
func (o Ops) ImportVariants(variants []VariantInput) *runtime.SliceFuture[int64] {
	return o.pl.ImportVariants(variants, o.tenant)
}

func (o Ops) Variants(product runtime.Arg[int64]) *runtime.SliceFuture[Variant] {
	return o.pl.ListVariants(o.tenant, product)
}

// ImportImages upserts images by product and position and returns the product of each one written.
// It holds the products as ImportVariants does; a second primary image of a product fails the
// pipeline with SecondPrimaryImage (AsBoundError).
func (o Ops) ImportImages(images []ImageInput) *runtime.SliceFuture[int64] {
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
	// The statement has no ORDER BY (it is read inside an If arm), so order them here: the
	// attributes by key, then the variant.
	slices.SortFunc(blockers, func(x, y ActivationBlocker) int {
		return cmp.Or(cmp.Compare(x.Kind, y.Kind), strings.Compare(x.Detail, y.Detail))
	})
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

// ImportRelations writes product relations by slug; symmetric kinds are stored once, whichever way
// they are given. Edges that make a product part of a bundle are written behind the guards of the
// bundle graph: the pipeline fails, and rolls back, when they close a cycle (BundleCycle), when a
// bundle that contains them would no longer read within the bounds of its expansion
// (BundleOverBounds), when they and every product they are made of have more than
// MaxBundleWalkLinks component links to check (TooManyLinksToCheck), when the bundles written to
// and those that contain them are more than
// MaxBundleContainers (TooManyContainers) or a product is part of more than MaxBundlesPerProduct
// bundles (TooManyBundles); AsBoundError tells them apart. At most MaxBundleEdgesPerImport such
// edges go in one call. It returns the subject (from) of each relation it wrote: one that was
// there already is not written again. The products made part of a bundle are held until the
// transaction ends, as the writes of their children hold them, and before the bundle graph's lock:
// a transaction that writes bundle edges after other writes of their products keeps the order. A
// part that did not exist when they were locked (created while the write waited for the graph) is
// skipped, as an unknown slug is: relating it would lock it after the graph's lock.
func (o Ops) ImportRelations(relations []RelationInput) (*runtime.SliceFuture[int64], error) {
	var edges []RelationInput
	for _, r := range relations {
		if r.Relation == PartOfBundle {
			edges = append(edges, r)
		}
	}
	if len(edges) > MaxBundleEdgesPerImport {
		return nil, fmt.Errorf("catalog: %d bundle edges in one import (at most %d)", len(edges),
			MaxBundleEdgesPerImport)
	}
	if len(edges) == 0 {
		return o.pl.ImportRelations(relations, o.tenant, runtime.Val("{}")), nil
	}
	platform.RequireReadCommitted(o.pl.Runtime(), string(RuleReadCommitted))
	held := o.pl.LockProducts(o.tenant, productSlugs(edges, func(r RelationInput) string {
		return r.FromSlug
	})).Arg()
	o.pl.LockBundleGraph(o.tenant)
	written := o.pl.ImportRelations(relations, o.tenant, held)
	bundles := productSlugs(edges, func(r RelationInput) string { return r.ToSlug })
	o.pl.BundleContainers(o.tenant, bundles, MaxBundleContainers).AssertRows(0).Label(
		string(RuleBundleContainers))
	o.pl.BundleCycle(o.tenant, bundles, int64(MaxBundleContainers+1)*int64(len(bundles))).
		AssertRows(0).Label(string(RuleBundlesAcyclic))
	verdict := o.pl.BundleChecks(o.tenant, bundles, MaxBundleContainers+1, MaxBundleDepth,
		MaxBundleLinks, MaxBundleWalkLinks, MaxBundleQuantity).Arg()
	o.pl.RefusedBundleWrite(verdict, verdictOverBudget).AssertRows(0).Label(
		string(RuleBundleWalkBudget))
	o.pl.RefusedBundleWrite(verdict, verdictOverBounds).AssertRows(0).Label(
		string(RuleBundlesWithinBounds))
	return written, nil
}

// The verdicts of BundleChecks besides 0 (every bundle the write changed is within its bounds).
const (
	verdictOverBudget int32 = 1 // the checks would read more than MaxBundleWalkLinks links
	verdictOverBounds int32 = 2 // a bundle passes a bound of its expansion
)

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
	// MaxBundleWalkLinks bounds the component links that the checks of a write read: they walk
	// the bundles it changes level by level, a level that several of them reach at the same depth
	// once (so a product in many bundles is read once for each depth it is at, not once for each
	// bundle). A write past it is refused (TooManyLinksToCheck), whatever each bundle's own
	// expansion; as with MaxBundleContainers, writes elsewhere in the graph (a bundle put into
	// more bundles, or given more components) can bring a bundle past it, and edges are not
	// deleted, so from then on nothing can be added to it or below it.
	MaxBundleWalkLinks = 20 * MaxBundleLinks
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
