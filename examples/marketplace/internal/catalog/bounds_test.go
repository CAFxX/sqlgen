package catalog_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog/internal/catalogdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// queued stands for the queuing of a write that the test's input cannot make invalid.
func queued(_ *runtime.SliceFuture[int64], err error) {
	if err != nil {
		panic(err)
	}
}

// boundOf is the bound err is, 0 when it is none.
func boundOf(err error) catalog.Bound {
	if b, ok := catalog.AsBoundError(err); ok {
		return b.Bound
	}
	return 0
}

// A bound error names its limit and keeps the database's error; only a violated bound is one.
func TestAsBoundError(t *testing.T) {
	t.Parallel()
	for constraint, want := range map[string]struct {
		bound catalog.Bound
		limit int64
	}{
		"product_has_too_many_images":    {catalog.TooManyImages, catalog.MaxImagesPerProduct},
		"product_is_in_too_many_bundles": {catalog.TooManyBundles, catalog.MaxBundlesPerProduct},
		"product_has_too_many_variants": {catalog.TooManyVariants,
			catalog.MaxVariantsPerProduct},
		"product_has_too_many_attribute_values": {catalog.TooManyAttributes,
			catalog.MaxAttributesPerProduct},
	} {
		cause := fmt.Errorf("wrapped: %w", &pgconn.PgError{ConstraintName: constraint})
		got, ok := catalog.AsBoundError(cause)
		if !ok || got.Bound != want.bound || got.Limit != want.limit || !errors.Is(got, cause) ||
			got.Error() == "" {
			t.Errorf("%s: %+v, %v", constraint, got, ok)
		}
	}
	for _, err := range []error{nil, errors.New("x"), &pgconn.PgError{},
		&pgconn.PgError{ConstraintName: "listings_price_minor_check"}} {
		if got, ok := catalog.AsBoundError(err); ok {
			t.Errorf("%v is %+v", err, got)
		}
	}
}

// sized is a marketplace to write the children of products into: through the module's statements,
// as the application does.
type sized struct {
	d      *testpg.DB
	s      *testpg.Shop
	app    *platform.DB
	op     *sql.DB
	wholes []string // slugs of products to be part of (more than any product may be part of)
}

func newSized(t *testing.T) *sized {
	t.Helper()
	d := testpg.Get(t)
	w := &sized{d: d, s: d.NewShop(t), app: d.Platform(t, platform.RoleApp),
		op: d.Open(t, platform.RoleOperator, false)}
	// attribute definitions to give values for: one beyond the limit, all applying to the category
	for i := 0; i <= catalog.MaxAttributesPerProduct; i++ {
		w.s.Exec(t, `INSERT INTO catalog.attribute_definitions (tenant_id, category_id, key, label,
				value_type) VALUES ($1, $2, $3, 'A', 'text')`, w.s.Tenant, w.s.Category,
			fmt.Sprintf("size_%03d", i))
	}
	for range catalog.MaxBundlesPerProduct + 2 {
		w.wholes = append(w.wholes, w.product(t))
	}
	return w
}

// product adds a product with no variant, image, attribute value or bundle, and returns its slug.
func (w *sized) product(t *testing.T) (slug string) {
	t.Helper()
	id := w.s.Product(t, "Sized")
	if err := w.op.QueryRow(`SELECT slug FROM catalog.products WHERE tenant_id = $1 AND id = $2`,
		int64(w.s.Tenant), id).Scan(&slug); err != nil {
		t.Fatal(err)
	}
	return slug
}

// kinds are the children a product is bounded in: each adds the rows numbered from, from+1, ...
// to the product (rows of one number are one row: adding them again changes nothing).
type kind struct {
	bound catalog.Bound
	limit int
	add   func(w *sized, c catalog.Ops, slug string, from, n int)
}

var kinds = map[string]kind{
	"variants": {catalog.TooManyVariants, catalog.MaxVariantsPerProduct,
		func(w *sized, c catalog.Ops, slug string, from, n int) {
			var in []catalog.VariantInput
			for i := from; i < from+n; i++ {
				in = append(in, catalog.VariantInput{ProductSlug: slug,
					SKU:  fmt.Sprintf("%s-%04d", strings.ToUpper(slug), i),
					Size: ptr(fmt.Sprint("S", i))})
			}
			c.ImportVariants(in)
		}},
	"images": {catalog.TooManyImages, catalog.MaxImagesPerProduct,
		func(w *sized, c catalog.Ops, slug string, from, n int) {
			var in []catalog.ImageInput
			for i := from; i < from+n; i++ {
				in = append(in, catalog.ImageInput{ProductSlug: slug, Position: int32(i),
					URL: fmt.Sprintf("https://img.example/%s/%d", slug, i)})
			}
			c.ImportImages(in)
		}},
	"attribute values": {catalog.TooManyAttributes, catalog.MaxAttributesPerProduct,
		func(w *sized, c catalog.Ops, slug string, from, n int) {
			var in []catalog.AttributeValueInput
			for i := from; i < from+n; i++ {
				in = append(in, catalog.AttributeValueInput{ProductSlug: slug,
					Key: fmt.Sprintf("size_%03d", i), Text: ptr("x")})
			}
			c.SetAttributes(in)
		}},
	"bundles": {catalog.TooManyBundles, catalog.MaxBundlesPerProduct,
		func(w *sized, c catalog.Ops, slug string, from, n int) {
			var in []catalog.RelationInput
			for i := from; i < from+n; i++ {
				in = append(in, catalog.RelationInput{FromSlug: slug, ToSlug: w.wholes[i],
					Relation: "part_of_bundle", Quantity: ptr(int32(1))})
			}
			queued(c.ImportRelations(in))
		}},
}

// write runs fn as one write pipeline of the application.
func (w *sized) write(fn func(c catalog.Ops)) error {
	return w.app.Write(context.Background(), w.s.Tenant, func(p *runtime.Pipeline) error {
		fn(catalog.In(p, w.s.Tenant))
		return nil
	})
}

// sizes of the product: what the counters say and what the rows are, in the order of kinds'
// columns (variants, images, attribute values, bundles).
func (w *sized) sizes(t *testing.T, slug string) (counted, rows [4]int) {
	t.Helper()
	err := w.op.QueryRow(`
		SELECT coalesce(max(z.variants), 0), coalesce(max(z.images), 0),
		       coalesce(max(z.attribute_values), 0), coalesce(max(z.bundles), 0),
		       (SELECT count(*) FROM catalog.variants x WHERE x.tenant_id = p.tenant_id
		          AND x.product_id = p.id),
		       (SELECT count(*) FROM catalog.product_images x WHERE x.tenant_id = p.tenant_id
		          AND x.product_id = p.id),
		       (SELECT count(*) FROM catalog.product_attribute_values x
		          WHERE x.tenant_id = p.tenant_id AND x.product_id = p.id),
		       (SELECT count(*) FROM catalog.product_relations x WHERE x.tenant_id = p.tenant_id
		          AND x.from_product_id = p.id AND x.relation = 'part_of_bundle')
		FROM catalog.products p
		LEFT JOIN catalog.product_sizes z ON z.tenant_id = p.tenant_id AND z.product_id = p.id
		WHERE p.tenant_id = $1 AND p.slug = $2 GROUP BY p.tenant_id, p.id`,
		int64(w.s.Tenant), slug).Scan(&counted[0], &counted[1], &counted[2], &counted[3],
		&rows[0], &rows[1], &rows[2], &rows[3])
	if err != nil {
		t.Fatal(err)
	}
	return counted, rows
}

// The size of a product is bounded: up to the limit a write is accepted, past it refused with the
// bound and nothing of it stored; one product's room is not another's; writing again what is
// stored takes no room; and of two writers racing for the last place exactly one gets it.
func TestProductSizeIsBounded(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	for name, k := range kinds {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			column := map[string]int{"variants": 0, "images": 1, "attribute values": 2,
				"bundles": 3}[name]
			full := func(slug string, n int) {
				t.Helper()
				counted, rows := w.sizes(t, slug)
				if counted[column] != n || rows[column] != n {
					t.Fatalf("counted %d, stored %d, want %d", counted[column], rows[column], n)
				}
			}
			add := func(slug string, from, n int) error {
				return w.write(func(c catalog.Ops) { k.add(w, c, slug, from, n) })
			}

			product := w.product(t)
			if err := add(product, 0, k.limit); err != nil {
				t.Fatalf("up to the limit: %v", err)
			}
			full(product, k.limit)
			if err := add(product, 0, k.limit); err != nil {
				t.Fatalf("writing again what is stored: %v", err)
			}
			full(product, k.limit)
			err := add(product, k.limit, 1)
			if b, ok := catalog.AsBoundError(err); !ok || b.Bound != k.bound ||
				b.Limit != int64(k.limit) {
				t.Fatalf("one past the limit: %v", err)
			}
			full(product, k.limit)

			over := w.product(t)
			if boundOf(add(over, 0, k.limit+1)) != k.bound {
				t.Fatalf("a batch past the limit was not refused")
			}
			full(over, 0)
			if err := add(w.product(t), 0, 1); err != nil {
				t.Fatalf("the room of one product is not another's: %v", err)
			}

			last := w.product(t)
			if err := add(last, 0, k.limit-1); err != nil {
				t.Fatal(err)
			}
			errs := testpg.Together(2, func(i int) error { return add(last, k.limit-1+i, 1) })
			if (errs[0] == nil) == (errs[1] == nil) {
				t.Fatalf("two writers of the last place: %v", errs)
			}
			for _, err := range errs {
				if err != nil && boundOf(err) != k.bound {
					t.Fatalf("the loser of the last place: %v", err)
				}
			}
			full(last, k.limit)
		})
	}
}

// Whatever mix of imports arrives, repeated, overlapping and concurrent as they are, the counters
// of a product are the numbers of its rows: the property the limits rest on.
func TestCountersAreTheNumberOfRows(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	products := []string{w.product(t), w.product(t), w.product(t)}
	r := rand.New(rand.NewPCG(11, 13))
	names := []string{"variants", "images", "attribute values", "bundles"}
	type write struct {
		name, slug string
		from, n    int
	}
	for step := range 20 {
		writes := make([]write, 3) // at once, often of the same rows
		for i := range writes {
			writes[i] = write{names[r.IntN(len(names))], products[r.IntN(len(products))],
				r.IntN(12), 1 + r.IntN(6)}
		}
		for i, err := range testpg.Together(len(writes), func(i int) error {
			x := writes[i]
			return w.write(func(c catalog.Ops) { kinds[x.name].add(w, c, x.slug, x.from, x.n) })
		}) {
			if err != nil {
				t.Fatalf("step %d, %+v: %v", step, writes[i], err)
			}
		}
		for _, slug := range products {
			if counted, rows := w.sizes(t, slug); counted != rows {
				t.Fatalf("step %d, %+v: counters %v, rows %v", step, writes, counted, rows)
			}
		}
	}
}

// Two imports of the same new rows (a retry, two workers of one feed) race: the second waits for
// the first on the unique index and then finds the rows there, and counts none of them.
func TestConcurrentImportsOfTheSameRowsCountThemOnce(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	for _, name := range []string{"variants", "images", "attribute values", "bundles"} {
		t.Run(name, func(t *testing.T) {
			slug := w.product(t)
			write := func(c catalog.Ops) { kinds[name].add(w, c, slug, 0, 2) }
			if err := race(t, w.d, w.s.Tenant, write, write); err != nil {
				t.Fatalf("the second import: %v", err)
			}
			if counted, rows := w.sizes(t, slug); counted != rows {
				t.Fatalf("counters %v, rows %v", counted, rows)
			}
		})
	}
}

// A write of a product's variants, images or attribute values holds the product row before it
// writes: it waits for a write of the product in flight. That is how two writes of one product's
// children take turns before either writes a row (without the turns two writers of the same new
// variant could both pass ON CONFLICT's check of the SKU and collide on the index of colour and
// size, which ON CONFLICT does not absorb; their counters would make them take turns only after).
func TestWritesOfAProductsChildrenHoldTheProduct(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	for _, name := range []string{"variants", "images", "attribute values"} {
		t.Run(name, func(t *testing.T) {
			slug := w.product(t)
			var id int64
			if err := w.op.QueryRow(`SELECT id FROM catalog.products WHERE tenant_id = $1
					AND slug = $2`, int64(w.s.Tenant), slug).Scan(&id); err != nil {
				t.Fatal(err)
			}
			if err := race(t, w.d, w.s.Tenant, func(c catalog.Ops) {
				c.MergeMetadata(id, []byte(`{"k": 1}`)).AssertRows(1)
			}, func(c catalog.Ops) { kinds[name].add(w, c, slug, 0, 1) }); err != nil {
				t.Fatalf("the write of a child: %v", err)
			}
			if counted, rows := w.sizes(t, slug); counted != rows {
				t.Fatalf("counters %v, rows %v", counted, rows)
			}
		})
	}
}

// A transaction that writes a product's attribute values or bundle memberships and then its
// variants, beside another that writes the same kind of child or the variants, does not deadlock:
// the second waits for the first at its first write, holding nothing of the product. A value
// write that held the product shared would let both hold it and then wait for each other to write
// it; a bundle write that counted the bundle without holding the product would hold its counter
// and wait for the product, which the other's variant write holds while it waits for the counter.
// The transactions are the test's own, not the retrying Write's: a deadlock fails one of them.
func TestChildWritesOfAProductThenItsVariantsDoNotDeadlock(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	pool := w.d.Open(t, platform.RoleApp, false)
	for _, c := range []struct{ first, other []string }{
		{[]string{"attribute values"}, []string{"attribute values", "variants"}},
		{[]string{"bundles"}, []string{"variants"}},
	} {
		t.Run(strings.Join(c.first, "+")+" beside "+strings.Join(c.other, "+"), func(t *testing.T) {
			slug := w.product(t)
			// run queues a write of one row of each kind on a pipeline of its own over tx, and
			// flushes it
			run := func(tx *sql.Tx, from int, names ...string) error {
				pl := catalogdb.New(pool).WithTx(tx).Pipeline(context.Background())
				for _, name := range names {
					kinds[name].add(w, catalog.In(pl.Runtime(), w.s.Tenant), slug, from, 1)
				}
				return pl.Flush()
			}
			// the holder's rollback, when the test ends early, runs first: the other then stops
			// waiting
			other, _ := testpg.BeginScoped(t, pool, w.s.Tenant, nil)
			holder, pid := testpg.BeginScoped(t, pool, w.s.Tenant, nil)
			if err := run(holder, 0, c.first...); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				err := run(other, 1, c.other...)
				if err == nil {
					err = other.Commit()
				}
				done <- err
			}()
			testpg.WaitBlockedBy(t, w.app.SQL(), pid, 1, done)
			if err := run(holder, 0, "variants"); err != nil {
				t.Fatalf("the first transaction: %v", err)
			}
			if err := holder.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("the second transaction: %v", err)
			}
			if counted, rows := w.sizes(t, slug); counted != rows || rows[0] != 2 {
				t.Fatalf("counters %v, rows %v", counted, rows)
			}
		})
	}
}

// An activation holds the drafts it publishes in id order, as every writer of products holds
// them, whatever plan its UPDATE runs: alone it locks them in the order of its scan, which the
// planner picks among indexes of equal cost (products_by_category: the drafts of one category,
// then of the next) or the table (in the order the rows are stored, here b before a, a having
// been updated since). A transaction that writes the variants of a and then of b (id order)
// deadlocked beside an activation of both that scanned the table.
func TestActivationsHoldTheProductsInIdOrder(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	var ids []int64
	slugs := []string{"draft-a", "draft-b"}
	for _, slug := range slugs {
		id := s.ID(t, `INSERT INTO catalog.products (tenant_id, slug, title, category_id)
			VALUES ($1, $2, 'Draft', $3) RETURNING id`, s.Tenant, slug, s.Category)
		s.Exec(t, `INSERT INTO catalog.variants (tenant_id, product_id, sku, size)
			VALUES ($1, $2, $3, '1')`, s.Tenant, id, strings.ToUpper(slug))
		ids = append(ids, id)
	}
	// a new title is a new index entry, so a new row version, stored after b
	s.Exec(t, `UPDATE catalog.products SET title = 'Draft A' WHERE tenant_id = $1 AND id = $2`,
		s.Tenant, ids[0])
	pool := d.Open(t, platform.RoleApp, false)
	variantOf := func(tx *sql.Tx, slug string) error {
		pl := catalogdb.New(pool).WithTx(tx).Pipeline(context.Background())
		catalog.In(pl.Runtime(), s.Tenant).ImportVariants([]catalog.VariantInput{{
			ProductSlug: slug, SKU: strings.ToUpper(slug) + "-2", Size: ptr("2")}})
		return pl.Flush()
	}
	other, _ := testpg.BeginScoped(t, pool, s.Tenant, nil)
	if _, err := other.Exec(`SET LOCAL enable_indexscan = off;
		SET LOCAL enable_bitmapscan = off`); err != nil {
		t.Fatal(err)
	}
	holder, pid := testpg.BeginScoped(t, pool, s.Tenant, nil)
	if err := variantOf(holder, slugs[0]); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		pl := catalogdb.New(pool).WithTx(other).Pipeline(context.Background())
		live := catalog.In(pl.Runtime(), s.Tenant).ActivateProducts(ids).AssertRows(2)
		err := pl.Flush()
		if err == nil {
			_, err = live.Get()
		}
		if err == nil {
			err = other.Commit()
		}
		done <- err
	}()
	testpg.WaitBlockedBy(t, pool, pid, 1, done)
	if err := variantOf(holder, slugs[1]); err != nil {
		t.Fatalf("the variants of a, then of b: %v", err)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the activation: %v", err)
	}
}

// Two imports of the same new products, given in other orders, insert them in one order (their
// slugs'): the second waits for the first at the first product, holding none. In the order it was
// given, the second inserted b and waited for a, which the first held, and the first then waited
// for b.
func TestImportsOfTheSameNewProductsTakeTurns(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	pool := d.Open(t, platform.RoleApp, false)
	importOf := func(tx *sql.Tx, slugs ...string) error {
		var in []catalog.ProductInput
		for _, slug := range slugs {
			in = append(in, catalog.ProductInput{Slug: slug, Title: "New", CategorySlug: "all"})
		}
		pl := catalogdb.New(pool).WithTx(tx).Pipeline(context.Background())
		catalog.In(pl.Runtime(), s.Tenant).ImportProducts(in).AssertRows(int64(len(in)))
		return pl.Flush()
	}
	other, _ := testpg.BeginScoped(t, pool, s.Tenant, nil)
	holder, pid := testpg.BeginScoped(t, pool, s.Tenant, nil)
	if err := importOf(holder, "new-a"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		err := importOf(other, "new-b", "new-a")
		if err == nil {
			err = other.Commit()
		}
		done <- err
	}()
	testpg.WaitBlockedBy(t, pool, pid, 1, done)
	if err := importOf(holder, "new-b"); err != nil {
		t.Fatalf("the first import, of a and then of b: %v", err)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the second import: %v", err)
	}
}

// A bundle write relates only the parts it held before the bundle graph's lock. Here the part is
// created while the write waits for the graph, and the writer of its variants then holds it and
// waits for the graph too: the bundle write, which saw the new part after its wait, counted the
// part's bundles at the counter the other held, and the two deadlocked.
func TestBundleWritesRelateOnlyThePartsTheyHeld(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	for _, slug := range []string{"held", "whole"} {
		s.Exec(t, `INSERT INTO catalog.products (tenant_id, slug, title, category_id)
			VALUES ($1, $2, 'P', $3)`, s.Tenant, slug, s.Category)
	}
	pool := d.Open(t, platform.RoleApp, false)
	// run flushes the writes of one pipeline over tx
	run := func(tx *sql.Tx, write func(c catalog.Ops)) error {
		pl := catalogdb.New(pool).WithTx(tx).Pipeline(context.Background())
		write(catalog.In(pl.Runtime(), s.Tenant))
		return pl.Flush()
	}
	// bundle makes part a component of "whole" and returns the subjects the write answers
	bundle := func(c catalog.Ops, part string) *runtime.SliceFuture[int64] {
		wrote, err := c.ImportRelations([]catalog.RelationInput{{FromSlug: part, ToSlug: "whole",
			Relation: catalog.PartOfBundle, Quantity: ptr(int32(1))}})
		queued(wrote, err)
		return wrote
	}
	// inTurn runs the writes and commits on a goroutine of its own
	inTurn := func(tx *sql.Tx, write func(c catalog.Ops)) <-chan error {
		done := make(chan error, 1)
		go func() {
			err := run(tx, write)
			if err == nil {
				err = tx.Commit()
			}
			done <- err
		}()
		return done
	}
	// the rollbacks run in the reverse order of the Begins: the graph's holder first
	late, _ := testpg.BeginScoped(t, pool, s.Tenant, nil)
	variants, _ := testpg.BeginScoped(t, pool, s.Tenant, nil)
	graph, pid := testpg.BeginScoped(t, pool, s.Tenant, nil)
	if err := run(graph, func(c catalog.Ops) { bundle(c, "held") }); err != nil {
		t.Fatal(err)
	}
	var lateWrote *runtime.SliceFuture[int64]
	lateDone := inTurn(late, func(c catalog.Ops) { lateWrote = bundle(c, "new") })
	testpg.WaitBlockedBy(t, pool, pid, 1, lateDone)
	s.Exec(t, `INSERT INTO catalog.products (tenant_id, slug, title, category_id)
		VALUES ($1, 'new', 'P', $2)`, s.Tenant, s.Category)
	if err := run(variants, func(c catalog.Ops) {
		c.ImportVariants([]catalog.VariantInput{{ProductSlug: "new", SKU: "NEW-1"}})
	}); err != nil {
		t.Fatal(err)
	}
	variantsDone := inTurn(variants, func(c catalog.Ops) { bundle(c, "new") })
	testpg.WaitBlockedBy(t, pool, pid, 2, variantsDone)
	if err := graph.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-lateDone; err != nil {
		t.Errorf("the bundle write that waited for the graph: %v", err)
	} else if got := ok(t, lateWrote.Get); len(got) != 0 {
		t.Errorf("the write that waited for the graph related %v, a part it did not hold", got)
	}
	if err := <-variantsDone; err != nil {
		t.Errorf("the writer of the variants and then of a bundle: %v", err)
	}
	var bundles int
	if err := s.DB().QueryRow(`SELECT bundles FROM catalog.product_sizes z
		JOIN catalog.products p ON p.tenant_id = z.tenant_id AND p.id = z.product_id
		WHERE p.tenant_id = $1 AND p.slug = 'new'`, int64(s.Tenant)).Scan(&bundles); err != nil {
		t.Fatal(err)
	}
	if bundles != 1 {
		t.Errorf("the new part is counted in %d bundles, want 1", bundles)
	}
	// the held parts are forwarded within the pipeline: a bundle write is still one round trip
	app, turns := d.PlatformCounting(t, platform.RoleApp)
	for i, part := range []string{"held", "new"} { // the first warms the statement shapes
		before := turns.Count()
		if err := app.Write(context.Background(), s.Tenant, func(p *runtime.Pipeline) error {
			bundle(catalog.In(p, s.Tenant), part)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if got := turns.Count() - before; i > 0 && got != 1 {
			t.Errorf("a bundle write took %d round trips, want 1", got)
		}
	}
}

// The writers of products and of their children take their locks in one order (ARCHITECTURE.md,
// "Locks are taken in one global order"), so that many of them at once over the same few products
// take turns and the server detects no deadlock (the retrying Write hides one: the test counts
// them on a database of its own). A pipeline is one write, or several in the order of the seed
// (products, variants, images, values, bundles), of products in any order, some of them new, and
// the order of their ids is not that of their slugs. Without the order, ImportProducts locked the
// products it updated in the order of its join's output, and a bundle write counted a product's
// bundles without holding the product.
func TestWritersOfProductsNeverDeadlock(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t)
	s := d.NewShop(t)
	const existing, created, wholes, keys = 4, 3, 6, 6
	slugs := make([]string, existing+created) // the last ones written by the first import of them
	for i := range slugs {
		slugs[i] = fmt.Sprintf("p%02d", i)
	}
	ids := make([]int64, existing)
	for i := existing - 1; i >= 0; i-- { // ids descend as slugs ascend: the two orders differ
		ids[i] = s.ID(t, `INSERT INTO catalog.products (tenant_id, slug, title, category_id)
			VALUES ($1, $2, 'P', $3) RETURNING id`, s.Tenant, slugs[i], s.Category)
	}
	var wholeSlugs []string
	for i := range wholes {
		wholeSlugs = append(wholeSlugs, fmt.Sprint("w", i))
		s.Exec(t, `INSERT INTO catalog.products (tenant_id, slug, title, category_id)
			VALUES ($1, $2, 'P', $3)`, s.Tenant, wholeSlugs[i], s.Category)
	}
	for i := range keys {
		s.Exec(t, `INSERT INTO catalog.attribute_definitions (tenant_id, category_id, key, label,
			value_type) VALUES ($1, $2, $3, 'A', 'text')`, s.Tenant, s.Category, fmt.Sprint("k", i))
	}
	var category string
	if err := s.DB().QueryRow(`SELECT slug FROM catalog.categories WHERE tenant_id = $1
		AND id = $2`, int64(s.Tenant), s.Category).Scan(&category); err != nil {
		t.Fatal(err)
	}
	writes := []func(c catalog.Ops, r *rand.Rand, set []int){
		func(c catalog.Ops, r *rand.Rand, set []int) {
			var in []catalog.ProductInput
			for _, i := range set {
				in = append(in, catalog.ProductInput{Slug: slugs[i],
					Title: fmt.Sprint("P", r.IntN(9)), CategorySlug: category})
			}
			c.ImportProducts(in)
		},
		func(c catalog.Ops, r *rand.Rand, set []int) {
			var in []catalog.VariantInput
			for _, i := range set {
				in = append(in, catalog.VariantInput{ProductSlug: slugs[i],
					SKU:  fmt.Sprintf("%s-%d", strings.ToUpper(slugs[i]), r.IntN(4)),
					Size: ptr(fmt.Sprint(r.IntN(4)))})
			}
			c.ImportVariants(in)
		},
		func(c catalog.Ops, r *rand.Rand, set []int) {
			var in []catalog.ImageInput
			for _, i := range set {
				in = append(in, catalog.ImageInput{ProductSlug: slugs[i],
					Position: int32(r.IntN(4)), URL: "https://img.example/x",
					Primary: r.IntN(4) == 0})
			}
			c.ImportImages(in)
		},
		func(c catalog.Ops, r *rand.Rand, set []int) {
			var in []catalog.AttributeValueInput
			for _, i := range set {
				in = append(in, catalog.AttributeValueInput{ProductSlug: slugs[i],
					Key: fmt.Sprint("k", r.IntN(keys)), Text: ptr("x")})
			}
			c.SetAttributes(in)
		},
		func(c catalog.Ops, r *rand.Rand, set []int) {
			var in []catalog.RelationInput
			for _, i := range set {
				in = append(in, catalog.RelationInput{FromSlug: slugs[i],
					ToSlug: wholeSlugs[r.IntN(wholes)], Relation: catalog.PartOfBundle,
					Quantity: ptr(int32(1))})
			}
			queued(c.ImportRelations(in))
		},
		func(c catalog.Ops, r *rand.Rand, set []int) {
			var in []int64
			for _, i := range set {
				if i < existing {
					in = append(in, ids[i])
				}
			}
			if len(in) > 0 {
				c.ActivateProducts(in)
			}
		},
	}
	app := d.Platform(t, platform.RoleApp)
	const workers, rounds = 8, 8
	for i, err := range testpg.Together(workers, func(i int) error {
		r := rand.New(rand.NewPCG(uint64(i), 17))
		for range rounds {
			var set []int
			for j := range slugs {
				if r.IntN(2) == 0 {
					set = append(set, j)
				}
			}
			if len(set) == 0 {
				set = []int{0}
			}
			var queue []int // one write, or several in the seed's order
			if r.IntN(2) == 0 {
				queue = []int{r.IntN(len(writes))}
			} else {
				for w := range writes {
					if r.IntN(2) == 0 {
						queue = append(queue, w)
					}
				}
			}
			err := app.Write(context.Background(), s.Tenant, func(p *runtime.Pipeline) error {
				c := catalog.In(p, s.Tenant)
				for _, w := range queue { // each in an order of its own: a writer orders its locks
					r.Shuffle(len(set), func(i, j int) { set[i], set[j] = set[j], set[i] })
					writes[w](c, r, set)
				}
				return nil
			})
			if _, refused := catalog.AsBoundError(err); err != nil && !refused {
				return fmt.Errorf("writes %v of %v: %w", queue, set, err)
			}
		}
		return nil
	}) {
		if err != nil {
			t.Errorf("worker %d: %v", i, err)
		}
	}
	app.SQL().Close()
	if n := d.Deadlocks(t, platform.RoleApp); n > 0 {
		t.Errorf("%d deadlocks detected by the server", n)
	}
}

// A variant with the colour and size of another of its product, or a second primary image, is
// refused with its bound, also when the other one was written by a transaction in flight.
func TestAnotherVariantOfTheSameOptionsOrPrimaryImageIsABound(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	for _, c := range []struct {
		bound       catalog.Bound
		first, then func(c catalog.Ops, slug string)
	}{
		{catalog.VariantOptionsTaken,
			func(c catalog.Ops, slug string) {
				c.ImportVariants([]catalog.VariantInput{{ProductSlug: slug, SKU: "A-" +
					strings.ToUpper(slug), Color: ptr("red"), Size: ptr("M")}})
			},
			func(c catalog.Ops, slug string) {
				c.ImportVariants([]catalog.VariantInput{{ProductSlug: slug, SKU: "B-" +
					strings.ToUpper(slug), Color: ptr("red"), Size: ptr("M")}})
			}},
		{catalog.SecondPrimaryImage,
			func(c catalog.Ops, slug string) {
				c.ImportImages([]catalog.ImageInput{{ProductSlug: slug, Position: 0, Primary: true,
					URL: "https://img.example/a"}})
			},
			func(c catalog.Ops, slug string) {
				c.ImportImages([]catalog.ImageInput{{ProductSlug: slug, Position: 1, Primary: true,
					URL: "https://img.example/b"}})
			}},
	} {
		committed := w.product(t)
		if err := w.write(func(o catalog.Ops) { c.first(o, committed) }); err != nil {
			t.Fatal(err)
		}
		err := w.write(func(o catalog.Ops) { c.then(o, committed) })
		if b, ok := catalog.AsBoundError(err); !ok || b.Bound != c.bound || b.Limit != 0 ||
			b.Error() == "" {
			t.Errorf("bound %d against a committed write: %v", c.bound, err)
		}
		inFlight := w.product(t)
		err = race(t, w.d, w.s.Tenant, func(o catalog.Ops) { c.first(o, inFlight) },
			func(o catalog.Ops) { c.then(o, inFlight) })
		if boundOf(err) != c.bound {
			t.Errorf("bound %d against a write in flight: %v", c.bound, err)
		}
	}
}

// A relation that is not part of a bundle takes no place in the bundles of its product, and a
// relation is counted once whichever way it is written.
func TestOnlyBundlesAreCounted(t *testing.T) {
	t.Parallel()
	w := newSized(t)
	a, b := w.product(t), w.product(t)
	err := w.write(func(c catalog.Ops) {
		queued(c.ImportRelations([]catalog.RelationInput{
			{FromSlug: a, ToSlug: b, Relation: "accessory_to"},
			{FromSlug: a, ToSlug: b, Relation: "compatible_with"},
			{FromSlug: b, ToSlug: a, Relation: "substitute_for"},
			{FromSlug: a, ToSlug: b, Relation: "part_of_bundle", Quantity: ptr(int32(1))},
			{FromSlug: a, ToSlug: b, Relation: "part_of_bundle", Quantity: ptr(int32(2))},
		}))
	})
	if err != nil {
		t.Fatal(err)
	}
	if counted, rows := w.sizes(t, a); counted[3] != 1 || rows[3] != 1 {
		t.Errorf("counters %v, rows %v: one bundle", counted, rows)
	}
	if counted, rows := w.sizes(t, b); counted[3] != 0 || rows[3] != 0 {
		t.Errorf("the whole is part of nothing: counters %v, rows %v", counted, rows)
	}
}

// A decimal attribute is stored exactly or refused, never rounded: a number of up to 14 digits
// before the point and 4 after reads back as written, one with more of either is refused.
func TestDecimalAttributesAreExact(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	app := d.Platform(t, platform.RoleApp)
	ctx := context.Background()
	r := rand.New(rand.NewPCG(7, 7))
	slug := tn.ByCategory["laptops"][0]

	set := func(value string) error {
		return app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
			catalog.In(p, tn.ID).SetAttributes([]catalog.AttributeValueInput{{ProductSlug: slug,
				Key: "screen_in", Decimal: decimal(t, value)}}).AssertRows(1)
			return nil
		})
	}
	get := func() *platform.Decimal {
		var attrs *runtime.SliceFuture[catalog.ProductAttribute]
		read(t, app, tn.ID, func(c catalog.Ops) {
			attrs = c.Attributes(runtime.Val(tn.Products[slug]))
		})
		for _, a := range ok(t, attrs.Get) {
			if a.Key == "screen_in" {
				return a.DecValue
			}
		}
		return nil
	}
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('0' + r.IntN(10))
		}
		return string(b)
	}
	for range 40 {
		value := digits(1 + r.IntN(14))
		if frac := r.IntN(5); frac > 0 {
			value += "." + digits(frac)
		}
		want, err := platform.ParseDecimal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := set(value); err != nil {
			t.Fatalf("%s: %v", value, err)
		}
		if got := get(); got == nil || *got != want {
			t.Fatalf("wrote %s, read %v", value, got)
		}
	}
	last := get()
	for _, value := range []string{"1.00001", "0.123456789", "100000000000000",
		"123456789012345.5"} {
		if err := set(value); platform.Constraint(err) != "product_attribute_values_decimal_range" {
			t.Errorf("%s: %v, want it refused as out of range", value, err)
		}
	}
	if got := get(); got == nil || *got != *last {
		t.Errorf("refused writes changed the value from %v to %v", last, got)
	}
}
