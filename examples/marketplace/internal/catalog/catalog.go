// Package catalog owns brands, the category tree, products, variants, typed attributes (EAV), the
// product relation graph and product images.
//
// What other modules may use is in this file and contract.go: typed operations that queue on a
// shared pipeline (In), the streaming lane (Module) and named queries (VariantCards,
// CategorySubtree). The tables and the generated package stay private; the one thing another
// module's migration may reference is a key table (products, variants, categories: see
// ARCHITECTURE.md).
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
	"iter"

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
	ProductHit          = catalogdb.ProductHit
	ActivationBlocker   = catalogdb.ActivationBlocker
	Variant             = catalogdb.Variant
	Image               = catalogdb.Image
	Related             = catalogdb.Related
	Reachable           = catalogdb.Reachable
	BundleComponent     = catalogdb.BundleComponent
	ProductExport       = catalogdb.ProductExport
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

// Children lists the direct children of a category (nil lists the roots).
func (o Ops) Children(parent *int64) *runtime.SliceFuture[Category] {
	return o.pl.ChildCategories(o.tenant, parent)
}

// Tree lists a category and everything below it, depth first.
func (o Ops) Tree(root int64) *runtime.SliceFuture[CategoryNode] {
	return o.pl.CategoryTree(o.tenant, root)
}

// Breadcrumb lists the path from the root down to a category.
func (o Ops) Breadcrumb(category int64) *runtime.SliceFuture[CategoryCrumb] {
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
	return o.pl.SetProductAttributes(o.tenant, values)
}

func (o Ops) Attributes(product int64) *runtime.SliceFuture[ProductAttribute] {
	return o.pl.ProductAttributes(o.tenant, product)
}

// ImportProducts upserts products by slug and returns their ids.
func (o Ops) ImportProducts(products []ProductInput) *runtime.SliceFuture[ProductRef] {
	return o.pl.ImportProducts(o.tenant, products)
}

func (o Ops) Product(id int64) *runtime.RowFuture[ProductDetail] {
	return o.pl.GetProduct(o.tenant, id)
}

func (o Ops) MergeMetadata(id int64, patch []byte) *runtime.ExecFuture {
	return o.pl.MergeProductMetadata(patch, o.tenant, id)
}

func (o Ops) Retire(id int64) *runtime.ExecFuture { return o.pl.RetireProduct(o.tenant, id) }

func (o Ops) ImportVariants(variants []VariantInput) *runtime.ExecFuture {
	return o.pl.ImportVariants(o.tenant, variants)
}

func (o Ops) Variants(product int64) *runtime.SliceFuture[Variant] {
	return o.pl.ListVariants(o.tenant, product)
}

func (o Ops) ImportImages(images []ImageInput) *runtime.ExecFuture {
	return o.pl.ImportImages(o.tenant, images)
}

func (o Ops) Images(product int64) *runtime.SliceFuture[Image] {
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

// ImportRelations writes product relations by slug; symmetric kinds are stored once, whichever way
// they are given.
func (o Ops) ImportRelations(relations []RelationInput) *runtime.ExecFuture {
	return o.pl.ImportRelations(o.tenant, relations)
}

// Related lists the direct neighbours of a product over the given relation kinds.
func (o Ops) Related(product int64, relations ...string) *runtime.SliceFuture[Related] {
	return o.pl.RelatedProducts(product, o.tenant, relations)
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

// BundleComponents explodes a bundle into its leaf components with their total quantities.
func (o Ops) BundleComponents(bundle int64) *runtime.SliceFuture[BundleComponent] {
	return o.pl.BundleComponents(o.tenant, bundle)
}

// SearchFilter selects active products. Every field is optional; the zero value matches everything.
type SearchFilter struct {
	Brand      string         // brand slug
	Categories *runtime.Query // a query of category ids (see CategorySubtree)
	Text       string         // web-search syntax over title and description
	// together with OptionValue: products whose enum attribute has that option
	OptionKey   string
	OptionValue string
}

// SearchSort is the order of search results: TitleAsc, TitleDesc, or the zero value (the
// statement's own order: title ascending, then id).
type SearchSort = catalogdb.SearchProductsOrder

// SearchCursor continues a search after a hit: the zero value is the first page.
type SearchCursor = catalogdb.SearchProductsSeek

// TitleAsc sorts by title, ascending; TitleDesc descending. The unique id breaks ties.
var (
	TitleAsc  = catalogdb.SearchProductsOrderOf(catalogdb.SearchProductsOrderByTitle.Asc())
	TitleDesc = catalogdb.SearchProductsOrderOf(catalogdb.SearchProductsOrderByTitle.Desc())
)

// NextCursor is the cursor after the last hit of a page that was sorted by sort.
func NextCursor(last ProductHit, sort SearchSort) SearchCursor {
	return catalogdb.SearchProductsSeekAfter(last, sort)
}

// Search returns one page (at most limit hits) of active products, by keyset.
func (o Ops) Search(f SearchFilter, sort SearchSort, after SearchCursor,
	limit int) *runtime.SliceFuture[ProductHit] {
	var buf [4]catalogdb.SearchProductsOption
	opts := buf[:0]
	if f.Brand != "" {
		opts = append(opts, catalogdb.OfBrand(f.Brand))
	}
	if f.Categories != nil {
		opts = append(opts, catalogdb.InCategories(*f.Categories))
	}
	if f.Text != "" {
		opts = append(opts, catalogdb.MatchingText(f.Text))
	}
	if f.OptionKey != "" {
		opts = append(opts, catalogdb.WithOption(f.OptionKey, f.OptionValue))
	}
	return o.pl.SearchProducts(catalogdb.SearchProductsParams{
		TenantID: o.tenant, Sort: sort, After: after, Limit: int64(limit),
	}, opts...)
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
