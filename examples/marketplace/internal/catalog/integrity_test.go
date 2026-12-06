package catalog_test

import (
	"context"
	"database/sql"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog/internal/catalogdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// race runs the first operations in a transaction that stays open, then the second's in another
// one, which must wait for the first (they take the tenant's tree lock): the first is committed
// then, and race returns what became of the second. The first's transaction is held between the
// module's own statements and the commit, by flushing a pipeline of the module's generated package
// over it.
func race(t *testing.T, d *testpg.DB, tenant platform.TenantID,
	first, second func(catalog.Ops)) error {
	t.Helper()
	ctx := context.Background()
	pool, app := d.Open(t, platform.RoleApp, false), d.Platform(t, platform.RoleApp)
	tx, pid := testpg.BeginScoped(t, pool, tenant, nil)
	pl := catalogdb.New(pool).WithTx(tx).Pipeline(ctx)
	first(catalog.In(pl.Runtime(), tenant))
	if err := pl.Flush(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
			second(catalog.In(p, tenant))
			return nil
		})
	}()
	testpg.WaitBlockedBy(t, pool, pid, done)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return <-done
}

// A value write and a write that strands it (a move of the product's category, or of the product to
// another category) are each legal against the committed state, and not together: the second waits
// for the first (the move for the tree lock the value write holds shared, the product's change for
// the product row the value write holds), then checks against what the first committed. Each order.
func TestValueWritesAndStrandingWritesSerialise(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	ctx := context.Background()

	// r is a root with the attribute k, x a child of r with the product p, y another root: moving x
	// under y, or p to y, takes p out of the reach of k.
	setup := func(t *testing.T) (tenant platform.TenantID, x, y int64) {
		tenant = d.NewTenant(t)
		if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
			c := catalog.In(p, tenant)
			c.UpsertCategories([]catalog.CategoryInput{{Slug: "r", Name: "R"}, {Slug: "y",
				Name: "Y"}}).AssertRows(2)
			c.UpsertCategories([]catalog.CategoryInput{{Slug: "x", Name: "X",
				ParentSlug: ptr("r")}}).AssertRows(1)
			c.UpsertAttributeDefinitions([]catalog.AttributeDefinitionInput{{CategorySlug: "r",
				Key: "k", Label: "K", ValueType: catalog.TypeInteger}}).AssertRows(1)
			c.ImportProducts([]catalog.ProductInput{{Slug: "p", Title: "P",
				CategorySlug: "x"}}).AssertRows(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var fx, fy *runtime.RowFuture[catalog.Category]
		read(t, app, tenant, func(c catalog.Ops) {
			fx, fy = c.CategoryBySlug("x"), c.CategoryBySlug("y")
		})
		return tenant, ok(t, fx.Get).ID, ok(t, fy.Get).ID
	}
	write := func(c catalog.Ops) {
		c.SetAttributes([]catalog.AttributeValueInput{{ProductSlug: "p", Key: "k",
			Int: ptr(int64(1))}}).AssertRows(1)
	}
	for _, strand := range []struct {
		name string
		do   func(c catalog.Ops, x, y int64)
	}{
		{"a category move", func(c catalog.Ops, x, y int64) { c.MoveCategory(x, &y) }},
		{"a product's change of category", func(c catalog.Ops, _, _ int64) {
			c.ImportProducts([]catalog.ProductInput{{Slug: "p", Title: "P", CategorySlug: "y"}}).
				AssertRows(1)
		}},
	} {
		t.Run(strand.name+" after the value", func(t *testing.T) {
			tenant, x, y := setup(t)
			err := race(t, d, tenant, write, func(c catalog.Ops) { strand.do(c, x, y) })
			if got := catalog.Violated(err); got != catalog.RuleValuesApply {
				t.Fatalf("the write after the value: %v, want the values refusal", err)
			}
		})
		t.Run(strand.name+" before the value", func(t *testing.T) {
			tenant, x, y := setup(t)
			err := race(t, d, tenant, func(c catalog.Ops) { strand.do(c, x, y) }, write)
			if got := catalog.Violated(err); got != catalog.RuleValuesApply {
				t.Fatalf("the value after the stranding write: %v, want the values refusal", err)
			}
		})
	}
}

// The writes that depend on the category tree rely on seeing the changes of the writer they waited
// for, which only READ COMMITTED gives: under any other isolation level they are refused (a check
// against a stale tree could commit a cycle, and a cycle makes every recursive query of the tree
// loop). The same operations, flushed over a transaction of each level.
func TestTreeWritesRefuseSnapshotIsolation(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	pool := d.Open(t, platform.RoleApp, false)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tenant)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "a", Name: "A"}, {
			Slug: "b", Name: "B"}}).AssertRows(2)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var fs []*runtime.RowFuture[catalog.Category]
	read(t, app, tenant, func(c catalog.Ops) {
		fs = append(fs, c.CategoryBySlug("a"), c.CategoryBySlug("b"))
	})
	a, b := ok(t, fs[0].Get).ID, ok(t, fs[1].Get).ID

	for name, op := range map[string]func(c catalog.Ops){
		"a move": func(c catalog.Ops) { c.MoveCategory(a, &b) },
		"an attribute write": func(c catalog.Ops) {
			c.SetAttributes([]catalog.AttributeValueInput{{ProductSlug: "p", Key: "k"}})
		},
		"a product import": func(c catalog.Ops) {
			c.ImportProducts([]catalog.ProductInput{{Slug: "p", Title: "P", CategorySlug: "a"}})
		},
	} {
		for _, level := range []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelRepeatableRead,
			sql.LevelSerializable} {
			tx, _ := testpg.BeginScoped(t, pool, tenant, &sql.TxOptions{Isolation: level})
			pl := catalogdb.New(pool).WithTx(tx).Pipeline(ctx)
			op(catalog.In(pl.Runtime(), tenant))
			err := pl.Flush()
			tx.Rollback()
			if got, want := catalog.Violated(err) == catalog.RuleReadCommitted,
				level != sql.LevelReadCommitted; got != want {
				t.Errorf("%s at isolation level %v: %v, refused for it = %v, want %v", name, level,
					err, got, want)
			}
		}
	}
}

// Attribute values stay applicable to their product's category, whichever write could strand one:
// a value of an attribute of another branch, a product that changes category, a category that is
// moved with products below it. Each refusal is the module's (the statements that wrote were
// rolled back with the pipeline), and what keeps the values applicable is allowed. Every write runs
// in a transaction that is rolled back: the shared dataset is not changed.
func TestWritesKeepAttributeValuesApplicable(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	pool := d.Open(t, platform.RoleApp, false)
	ctx := context.Background()

	try := func(fn func(c catalog.Ops)) error {
		t.Helper()
		tx, _ := testpg.BeginScoped(t, pool, tn.ID, nil)
		defer tx.Rollback()
		pl := catalogdb.New(pool).WithTx(tx).Pipeline(ctx)
		fn(catalog.In(pl.Runtime(), tn.ID))
		return pl.Flush()
	}
	id := func(slug string) int64 { return tn.Categories[slug] }
	move := func(slug, under string) func(catalog.Ops) {
		return func(c catalog.Ops) { c.MoveCategory(id(slug), ptr(id(under))) }
	}
	laptop := tn.ByCategory["laptops"][0]

	cases := []struct {
		name string
		do   func(catalog.Ops)
		want catalog.Rule
	}{
		{"the laptops' attributes belong to computers", move("laptops", "fashion"),
			catalog.RuleValuesApply},
		{"and to everything below it", move("computers", "fashion"), catalog.RuleValuesApply},
		{"still under electronics: its attributes still apply", move("audio", "keyboards"), ""},
		{"the cycle guard is in front", move("computers", "laptops"), catalog.RuleAcyclic},
		{"an attribute of monitors on a laptop", func(c catalog.Ops) {
			c.SetAttributes([]catalog.AttributeValueInput{
				{ProductSlug: laptop, Key: "refresh_hz", Int: ptr(int64(144))}})
		}, catalog.RuleValuesApply},
		{"an attribute of computers on a laptop", func(c catalog.Ops) {
			c.SetAttributes([]catalog.AttributeValueInput{
				{ProductSlug: laptop, Key: "memory_gb", Int: ptr(int64(32))}})
		}, ""},
		{"a product moved away from the category its values belong to", func(c catalog.Ops) {
			c.ImportProducts([]catalog.ProductInput{{Slug: laptop, Title: "A laptop",
				CategorySlug: "fiction"}})
		}, catalog.RuleValuesApply},
		{"a product re-imported where it is", func(c catalog.Ops) {
			c.ImportProducts([]catalog.ProductInput{{Slug: laptop, Title: "A laptop",
				CategorySlug: "laptops"}})
		}, ""},
	}
	for _, tc := range cases {
		if got := catalog.Violated(try(tc.do)); got != tc.want {
			t.Errorf("%s: violated %q, want %q", tc.name, got, tc.want)
		}
	}

	// A batch is checked as a whole, whichever of its products the offending write is for (the
	// products are checked in the order of their slugs).
	batch := slices.Clone(tn.ByCategory["laptops"][:3])
	slices.Sort(batch)
	for bad := range batch {
		values := make([]catalog.AttributeValueInput, len(batch))
		products := make([]catalog.ProductInput, len(batch))
		for i, slug := range batch {
			key := "memory_gb" // the laptops'
			if i == bad {
				key = "refresh_hz" // the monitors'
			}
			values[i] = catalog.AttributeValueInput{ProductSlug: slug, Key: key,
				Int: ptr(int64(32))}
			products[i] = catalog.ProductInput{Slug: slug, Title: slug, CategorySlug: "laptops"}
		}
		products[bad].CategorySlug = "fiction"
		for name, do := range map[string]func(catalog.Ops){
			"values":   func(c catalog.Ops) { c.SetAttributes(values) },
			"products": func(c catalog.Ops) { c.ImportProducts(products) },
		} {
			if got := catalog.Violated(try(do)); got != catalog.RuleValuesApply {
				t.Errorf("a batch of %s with the offending one at %d of %d: violated %q", name, bad,
					len(batch), got)
			}
		}
	}
}

// What a definition applies to is its category, which no application role can change: the column is
// left out of the UPDATE privilege (an INSERT ... ON CONFLICT DO UPDATE of the others still works).
func TestDefinitionCategoryIsFixed(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	for _, role := range []string{platform.RoleApp, platform.RoleOperator} {
		db := d.Open(t, role, false)
		tx, _ := testpg.BeginScoped(t, db, tn.ID, nil)
		_, err := tx.Exec(`UPDATE catalog.attribute_definitions SET category_id = $2
			WHERE tenant_id = $1 AND key = 'memory_gb'`, int64(tn.ID), tn.Categories["fashion"])
		if platform.SQLState(err) != "42501" {
			t.Errorf("%s moving a definition to another category: %v, want insufficient privilege",
				role, err)
		}
		tx.Rollback()
		tx, _ = testpg.BeginScoped(t, db, tn.ID, nil)
		if _, err := tx.Exec(`UPDATE catalog.attribute_definitions SET label = 'Memory'
			WHERE tenant_id = $1 AND key = 'memory_gb'`, int64(tn.ID)); err != nil {
			t.Errorf("%s changing a label: %v", role, err)
		}
		tx.Rollback()
	}
}

// closeCycle makes the categories a and b each other's parent, on the control plane: a write around
// the module, which the module's own never allows.
func closeCycle(t *testing.T, op *sql.DB, tenant platform.TenantID, a, b int64) {
	t.Helper()
	if _, err := op.Exec(`UPDATE catalog.categories SET parent_id = $3
		WHERE tenant_id = $1 AND id = $2`, int64(tenant), a, b); err != nil {
		t.Fatal(err)
	}
}

// The category tree is acyclic by the module's writes, not by a constraint: a cycle written around
// the module (the control plane, the owner) must not make the reads that walk the tree run until
// the deadline. Each read of a tree or of a lineage ends, whichever way it walks, and still answers
// what it can: the categories a and b are each other's parent, the active product p is in b, the
// active product q in the unrelated category c (a read of the subtree of a that looks for q's
// category in it never finds it, and so has to walk all of it).
func TestReadsOfACycleEnd(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	var refs *runtime.SliceFuture[catalog.ProductRef]
	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tenant)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "a", Name: "A"}, {Slug: "c", Name: "C"}}).
			AssertRows(2)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "b", Name: "B", ParentSlug: ptr("a")}}).
			AssertRows(1)
		refs = c.ImportProducts([]catalog.ProductInput{{Slug: "p", Title: "P", CategorySlug: "b"},
			{Slug: "q", Title: "Q", CategorySlug: "c"}})
		c.ImportVariants([]catalog.VariantInput{{ProductSlug: "p", SKU: "P-1"},
			{ProductSlug: "q", SKU: "Q-1"}}).AssertRows(2)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, r := range ok(t, refs.Get) {
		ids = append(ids, r.ID)
	}
	var live *runtime.SliceFuture[int64]
	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		live = catalog.In(p, tenant).ActivateProducts(ids)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := ok(t, live.Get); len(got) != 2 {
		t.Fatalf("%d of the 2 products went live", len(got))
	}
	var fa, fb *runtime.RowFuture[catalog.Category]
	read(t, app, tenant, func(c catalog.Ops) {
		fa, fb = c.CategoryBySlug("a"), c.CategoryBySlug("b")
	})
	a, b := ok(t, fa.Get), ok(t, fb.Get)
	closeCycle(t, op, tenant, a.ID, b.ID)

	// readWithin runs one read pipeline under a deadline that no read of two categories needs.
	readWithin := func(t *testing.T, fn func(c catalog.Ops)) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := app.Read(ctx, tenant, func(p *runtime.Pipeline) error {
			fn(catalog.In(p, tenant))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("Tree", func(t *testing.T) {
		var tree *runtime.SliceFuture[catalog.CategoryNode]
		readWithin(t, func(c catalog.Ops) { tree = c.Tree(a.ID) })
		got := ok(t, tree.Get)
		if len(got) != 2 || got[0].Slug != "a" || got[0].Depth != 0 || got[1].Slug != "b" ||
			got[1].Depth != 1 {
			t.Errorf("the subtree of a: %+v, want a (depth 0) then b (depth 1)", got)
		}
	})
	t.Run("Breadcrumb", func(t *testing.T) {
		var crumbs *runtime.SliceFuture[catalog.CategoryCrumb]
		readWithin(t, func(c catalog.Ops) { crumbs = c.Breadcrumb(runtime.Val(b.ID)) })
		got := ok(t, crumbs.Get)
		if len(got) != 2 || got[0].Slug != "a" || got[1].Slug != "b" {
			t.Errorf("the path to b: %+v, want a then b", got)
		}
	})
	t.Run("CategoryFacet and CategorySubtree", func(t *testing.T) {
		pa := d.PublicID(t, "catalog.categories", a.ID)
		var all, below *runtime.SliceFuture[catalog.CategoryCount]
		readWithin(t, func(c catalog.Ops) {
			all = c.CategoryFacet(&pa, catalog.Matches(tenant, catalog.MatchFilter{}))
			// the scope is the subtree of a, which is a cycle as well
			below = c.CategoryFacet(&pa,
				catalog.Matches(tenant, catalog.MatchFilter{Category: &pa}))
		})
		for name, f := range map[string]*runtime.SliceFuture[catalog.CategoryCount]{
			"the products": all, "the products below a": below} {
			if got := ok(t, f.Get); len(got) != 1 || got[0].Slug != "b" || got[0].Products != 1 {
				t.Errorf("%s under the children of a: %+v, want 1 under b", name, got)
			}
		}
	})
}

// The writes that walk a lineage end on a cycle as well, and still guard: the attributes a product
// has, the check of its values, the activation and what blocks it, the cycle guard of a move (c
// under b). The
// lineage of p's category b is {a, b}; the required attribute z is c's: no walk of the lineage
// finds c, so each has to go through all of it (a walk that finds what it looks for stops early).
func TestWritesAmidACycleEnd(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	tenant := d.NewTenant(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var refs *runtime.SliceFuture[catalog.ProductRef]
	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tenant)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "a", Name: "A"}, {Slug: "c", Name: "C"}}).
			AssertRows(2)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "b", Name: "B", ParentSlug: ptr("a")}}).
			AssertRows(1)
		required := func(category, key string) catalog.AttributeDefinitionInput {
			return catalog.AttributeDefinitionInput{CategorySlug: category, Key: key, Label: key,
				ValueType: catalog.TypeInteger, Required: true}
		}
		c.UpsertAttributeDefinitions([]catalog.AttributeDefinitionInput{required("a", "k"),
			required("c", "z")}).AssertRows(2)
		refs = c.ImportProducts([]catalog.ProductInput{{Slug: "p", Title: "P", CategorySlug: "b"}})
		c.ImportVariants([]catalog.VariantInput{{ProductSlug: "p", SKU: "P-1"}}).AssertRows(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p := ok(t, refs.Get)[0].ID
	var fa, fb, fc *runtime.RowFuture[catalog.Category]
	read(t, app, tenant, func(c catalog.Ops) {
		fa, fb, fc = c.CategoryBySlug("a"), c.CategoryBySlug("b"), c.CategoryBySlug("c")
	})
	a, b, c := ok(t, fa.Get).ID, ok(t, fb.Get).ID, ok(t, fc.Get).ID
	closeCycle(t, op, tenant, a, b)

	err := app.Write(ctx, tenant, func(pl *runtime.Pipeline) error {
		catalog.In(pl, tenant).SetAttributes([]catalog.AttributeValueInput{{ProductSlug: "p",
			Key: "z", Int: ptr(int64(1))}})
		return nil
	})
	if got := catalog.Violated(err); got != catalog.RuleValuesApply {
		t.Errorf("a value of c's attribute for a product of b: %v, want the values refusal", err)
	}
	var attrs *runtime.SliceFuture[catalog.AttributeDefinition]
	var first *catalog.Activation
	if err := app.Write(ctx, tenant, func(pl *runtime.Pipeline) error {
		cat := catalog.In(pl, tenant)
		attrs = cat.ApplicableAttributes(b)
		first = cat.Activate(p) // blocked: the required attribute k has no value
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := ok(t, attrs.Get); len(got) != 1 || got[0].Key != "k" {
		t.Errorf("the attributes of a product of b: %+v, want k", got)
	}
	if live, blockers, err := first.Result(); err != nil || live || len(blockers) != 1 ||
		blockers[0].Detail != "k" {
		t.Errorf("activation before k: live %v, blockers %+v (%v), want k", live, blockers, err)
	}
	var second *catalog.Activation
	if err := app.Write(ctx, tenant, func(pl *runtime.Pipeline) error {
		cat := catalog.In(pl, tenant)
		cat.SetAttributes([]catalog.AttributeValueInput{{ProductSlug: "p", Key: "k",
			Int: ptr(int64(1))}}).AssertRows(1)
		second = cat.Activate(p)
		cat.MoveCategory(c, &b).AssertRows(1) // the guard looks for c among b's ancestors: none
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if live, _, err := second.Result(); err != nil || !live {
		t.Errorf("activation after k: live %v (%v)", live, err)
	}
}
