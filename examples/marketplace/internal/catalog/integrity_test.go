package catalog_test

import (
	"context"
	"database/sql"
	"testing"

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

// A value write and a move that strands it are each legal against the committed state, and not
// together: the writes that depend on the tree hold it shared, the moves exclusively, so the second
// waits for the first and then checks against what it committed.
func TestValueWritesAndMovesSerialise(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	ctx := context.Background()

	// r is a root with the attribute k, x a child of r with the product p, y another root: moving
	// x under y takes p out of the reach of k.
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

	t.Run("the value first", func(t *testing.T) {
		tenant, x, y := setup(t)
		err := race(t, d, tenant, write, func(c catalog.Ops) { c.MoveCategory(x, &y) })
		if got := catalog.Violated(err); got != catalog.RuleValuesApply {
			t.Fatalf("the move after the value was written: %v, want the values refusal", err)
		}
	})
	t.Run("the move first", func(t *testing.T) {
		tenant, x, y := setup(t)
		err := race(t, d, tenant, func(c catalog.Ops) { c.MoveCategory(x, &y) }, write)
		if got := catalog.Violated(err); got != catalog.RuleValuesApply {
			t.Fatalf("the value written after the move: %v, want the values refusal", err)
		}
	})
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
