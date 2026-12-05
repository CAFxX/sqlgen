package catalog_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

func ptr[T any](v T) *T { return &v }

// read runs fn as one scoped read pipeline and fails the test on error.
func read(t *testing.T, db *platform.DB, tenant platform.TenantID, fn func(c catalog.Ops)) {
	t.Helper()
	if err := db.Read(context.Background(), tenant, func(p *runtime.Pipeline) error {
		fn(catalog.In(p, tenant))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func ok[T any](t *testing.T, get func() (T, error)) T {
	t.Helper()
	v, err := get()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// The category tree: a read of the subtree, the breadcrumb and the children is ONE round trip, the
// subtree comes back depth first, and the public CategorySubtree query agrees with it.
func TestCategoryTreeQueries(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	app, turns := d.PlatformCounting(t, platform.RoleApp)
	electronics, computers, laptops := tn.Categories["electronics"], tn.Categories["computers"],
		tn.Categories["laptops"]

	run := func() (tree []catalog.CategoryNode, crumbs []catalog.CategoryCrumb,
		kids []catalog.Category) {
		var tf *runtime.SliceFuture[catalog.CategoryNode]
		var cf *runtime.SliceFuture[catalog.CategoryCrumb]
		var kf *runtime.SliceFuture[catalog.Category]
		read(t, app, tn.ID, func(c catalog.Ops) {
			tf, cf, kf = c.Tree(electronics), c.Breadcrumb(laptops), c.Children(&computers)
		})
		return ok(t, tf.Get), ok(t, cf.Get), ok(t, kf.Get)
	}
	run() // warm the connection and the statement shapes
	before := turns.Count()
	tree, crumbs, kids := run()
	if got := turns.Count() - before; got != 1 {
		t.Errorf("three category reads took %d round trips, want 1", got)
	}

	if len(tree) != 12 || tree[0].Slug != "electronics" || tree[0].Depth != 0 {
		t.Fatalf("subtree of electronics: %d nodes, first %+v", len(tree), tree[0])
	}
	seen := map[int64]int32{}
	for i, n := range tree {
		if i > 0 && (n.ParentID == nil || seen[*n.ParentID] != n.Depth-1) {
			t.Errorf("node %s is not directly after its parent's depth: %+v", n.Slug, n)
		}
		seen[n.ID] = n.Depth
	}
	if got := slugs(crumbs); !slices.Equal(got, []string{"electronics", "computers", "laptops"}) {
		t.Errorf("breadcrumb = %v", got)
	}
	if got := childSlugs(kids); !slices.Equal(got, []string{"laptops", "monitors"}) {
		t.Errorf("children of computers = %v", got)
	}
}

func slugs(cs []catalog.CategoryCrumb) (out []string) {
	for _, c := range cs {
		out = append(out, c.Slug)
	}
	return out
}

func childSlugs(cs []catalog.Category) (out []string) {
	for _, c := range cs {
		out = append(out, c.Slug)
	}
	return out
}

// The category tree stays a tree: a move under one's own subtree is refused, also when many
// transactions race to build a cycle (each move is legal against the tree the others have not yet
// changed).
func TestCategoryTreeCannotBecomeCyclic(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	const n = 10
	ids := make([]int64, n)
	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tenant)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "c0", Name: "C0"}}).AssertRows(1)
		// a chain c0 <- c1 <- c2 ...: one level per statement, parents resolve by slug
		for i := 1; i < n; i++ {
			c.UpsertCategories([]catalog.CategoryInput{{Slug: fmt.Sprintf("c%d", i), Name: "C",
				ParentSlug: ptr(fmt.Sprintf("c%d", i-1))}}).AssertRows(1)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var fs []*runtime.RowFuture[catalog.Category]
	read(t, app, tenant, func(c catalog.Ops) {
		for i := range ids {
			fs = append(fs, c.CategoryBySlug(fmt.Sprintf("c%d", i)))
		}
	})
	for i, f := range fs {
		ids[i] = ok(t, f.Get).ID
	}

	move := func(id int64, parent *int64) error {
		return app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
			catalog.In(p, tenant).MoveCategory(id, parent).AssertFound()
			return nil
		})
	}

	t.Run("a move under the own subtree is refused", func(t *testing.T) {
		if err := move(ids[0], &ids[n-1]); !catalog.IsCategoryCycle(err) {
			t.Fatalf("moving the root under its deepest descendant: %v", err)
		}
		if err := move(ids[3], &ids[3]); !catalog.IsCategoryCycle(err) {
			t.Fatalf("a category as its own parent: %v", err)
		}
		if err := move(ids[n-1], &ids[0]); err != nil { // a legal move still works
			t.Fatal(err)
		}
	})

	t.Run("two opposite moves cannot both commit", func(t *testing.T) {
		// A under B and B under A are each legal against the committed tree. The second transaction
		// must wait for the first to finish and then see its result; without the per-tenant lock
		// both would commit.
		pool := d.Open(t, platform.RoleApp, false)
		begin := func() *sql.Tx {
			tx, err := pool.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)",
				fmt.Sprint(int64(tenant))); err != nil {
				t.Fatal(err)
			}
			return tx
		}
		a, b := ids[1], ids[2]
		const mv = `UPDATE catalog.categories SET parent_id = $2 WHERE tenant_id = (SELECT
			platform.current_tenant_id()) AND id = $1`
		if err := move(a, &ids[0]); err != nil { // start from two siblings
			t.Fatal(err)
		}
		if err := move(b, &ids[0]); err != nil {
			t.Fatal(err)
		}
		first, second := begin(), begin()
		var secondPID int
		if err := second.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(
			&secondPID); err != nil {
			t.Fatal(err)
		}
		defer first.Rollback()
		defer second.Rollback()
		if _, err := first.ExecContext(ctx, mv, a, b); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			if _, err := second.ExecContext(ctx, mv, b, a); err != nil {
				done <- err
				return
			}
			done <- second.Commit()
		}()
		for waiting := false; !waiting; {
			select {
			case err := <-done:
				t.Fatalf("the second move did not wait for the first (%v): both would commit and "+
					"form a cycle", err)
			default:
			}
			if err := pool.QueryRowContext(
				ctx,
				`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1
					AND wait_event = 'advisory')`, secondPID).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
		}
		if err := first.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !catalog.IsCategoryCycle(err) {
			t.Fatalf("the second move after the first committed: %v, want the cycle error", err)
		}
	})

	t.Run("concurrent moves never leave a cycle", func(t *testing.T) {
		var accepted, refused atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 6; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := rand.New(rand.NewPCG(uint64(w), 1))
				for i := 0; i < 10; i++ {
					id, parent := ids[r.IntN(n)], ids[r.IntN(n)]
					switch err := move(id, &parent); {
					case err == nil:
						accepted.Add(1)
					case catalog.IsCategoryCycle(err):
						refused.Add(1)
					default:
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		if accepted.Load() == 0 || refused.Load() == 0 {
			t.Fatalf("accepted %d, refused %d: the race did not exercise both outcomes",
				accepted.Load(), refused.Load())
		}
		// Every category must reach a root within n steps.
		op := d.Open(t, platform.RoleOperator, false)
		var stuck int
		if err := op.QueryRow(`
			WITH RECURSIVE walk(id, parent_id, steps) AS (
				SELECT id, parent_id, 0 FROM catalog.categories WHERE tenant_id = $1
				UNION ALL
				SELECT c.id, c.parent_id, w.steps + 1 FROM catalog.categories c JOIN walk w
				ON c.tenant_id = $1 AND c.id = w.parent_id WHERE w.steps <= $2)
			SELECT count(*) FROM walk WHERE steps > $2`, int64(tenant), n).Scan(
			&stuck); err != nil || stuck != 0 {
			t.Fatalf("%d walks never reached a root: the category tree has a cycle (%v)", stuck,
				err)
		}
		t.Logf("accepted %d moves, refused %d", accepted.Load(), refused.Load())
	})
}

// Typed EAV: the database refuses a value whose type, option, category or number of typed columns
// is wrong.
func TestAttributeValuesAreTypedAndScoped(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	op := d.Open(t, platform.RoleOperator, false)
	ctx := context.Background()

	var laptop, memory, processor, refresh, layoutOpt int64
	scan := func(dst *int64, q string, args ...any) {
		t.Helper()
		if err := op.QueryRowContext(ctx, q, append([]any{int64(tn.ID)}, args...)...).Scan(
			dst); err != nil {
			t.Fatal(err)
		}
	}
	// a laptop with no memory or processor yet
	scan(&laptop, `SELECT id FROM catalog.products WHERE tenant_id = $1 AND id = $2`,
		tn.DraftMissingAttribute)
	scan(&memory,
		`SELECT id FROM catalog.attribute_definitions WHERE tenant_id = $1 AND key = 'memory_gb'`)
	scan(&processor,
		`SELECT id FROM catalog.attribute_definitions WHERE tenant_id = $1 AND key = 'processor'`)
	scan(&refresh,
		`SELECT id FROM catalog.attribute_definitions WHERE tenant_id = $1 AND key = 'refresh_hz'`)
	scan(&layoutOpt,
		`SELECT o.id FROM catalog.attribute_options o JOIN catalog.attribute_definitions d
			ON d.tenant_id = o.tenant_id AND d.id = o.attribute_id WHERE o.tenant_id = $1
			AND d.key = 'layout' LIMIT 1`)

	// Every statement runs in a transaction that is rolled back, so the shared dataset is
	// untouched.
	try := func(name, want, stmt string, args ...any) {
		t.Helper()
		tx, err := op.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, stmt, append([]any{int64(tn.ID)}, args...)...)
		if got := platform.Constraint(err); got != want {
			t.Errorf("%s: constraint %q (%v), want %q", name, got, err, want)
		}
	}
	const ins = `INSERT INTO catalog.product_attribute_values (tenant_id, product_id, attribute_id,
		value_type, %s) VALUES ($1, $2, $3, $4, %s)`
	try("text in an integer attribute: the discriminator must match the definition",
		"product_attribute_values_tenant_id_attribute_id_value_type_fkey",
		fmt.Sprintf(ins, "text_value", "$5"), laptop, memory, "text", "lots")
	try("an integer attribute with its text column set",
		"product_attribute_values_one_typed_column",
		fmt.Sprintf(ins, "text_value", "$5"), laptop, memory, "integer", "lots")
	try("two typed columns set", "product_attribute_values_one_typed_column",
		fmt.Sprintf(ins, "int_value, bool_value", "$5, true"), laptop, memory, "integer", 16)
	try("no typed column set", "product_attribute_values_one_typed_column",
		fmt.Sprintf(ins, "int_value", "NULL"), laptop, memory, "integer")
	try("an enum option of another attribute",
		"product_attribute_values_tenant_id_attribute_id_option_id_fkey",
		fmt.Sprintf(ins, "option_id", "$5"), laptop, processor, "enum", layoutOpt)
	try("an attribute of monitors on a laptop", "product_attribute_values_applies",
		fmt.Sprintf(ins, "int_value", "$5"), laptop, refresh, "integer", 144)
	try("moving a product away from the category its values belong to",
		"products_category_keeps_values",
		`UPDATE catalog.products SET category_id = (SELECT id FROM catalog.categories
			WHERE tenant_id = $1 AND slug = 'fiction') WHERE tenant_id = $1 AND id = $2`, laptop)
	try("options exist only for enum attributes",
		"attribute_options_tenant_id_attribute_id_value_type_fkey",
		`INSERT INTO catalog.attribute_options (tenant_id, attribute_id, value, label) VALUES ($1,
			$2, 'x', 'X')`, memory)
}

// SetAttributes writes typed values by natural key and reads them back typed; an enum option the
// attribute does not have is an error, not a silently dropped value.
func TestSetAndReadAttributes(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	app := d.Platform(t, platform.RoleApp)
	ctx := context.Background()
	slug := tn.ByCategory["laptops"][0]

	var attrs *runtime.SliceFuture[catalog.ProductAttribute]
	if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tn.ID)
		c.SetAttributes([]catalog.AttributeValueInput{
			{ProductSlug: slug, Key: "screen_in", Decimal: ptr(15.6)},
			{ProductSlug: slug, Key: "memory_gb", Int: ptr(int64(64))},
			{ProductSlug: slug, Key: "processor", Option: ptr("x86-i7")},
			{ProductSlug: slug, Key: "touchscreen", Bool: ptr(true)},
		}).AssertRows(4)
		attrs = c.Attributes(tn.Products[slug])
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got := map[string]catalog.ProductAttribute{}
	for _, a := range ok(t, attrs.Get) {
		got[a.Key] = a
	}
	if a := got["screen_in"]; a.DecValue == nil || *a.DecValue != 15.6 || a.Unit == nil ||
		*a.Unit != "in" {
		t.Errorf("screen_in = %+v", a)
	}
	if a := got["memory_gb"]; a.IntValue == nil || *a.IntValue != 64 {
		t.Errorf("memory_gb = %+v", a)
	}
	if a := got["processor"]; a.OptionValue == nil || *a.OptionValue != "x86-i7" ||
		a.OptionLabel == nil || *a.OptionLabel != "X86-i7" {
		t.Errorf("processor = %+v", a)
	}
	if a := got["touchscreen"]; a.BoolValue == nil || !*a.BoolValue {
		t.Errorf("touchscreen = %+v", a)
	}

	err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
		catalog.In(p, tn.ID).SetAttributes([]catalog.AttributeValueInput{
			{ProductSlug: slug, Key: "processor", Option: ptr("quantum")}})
		return nil
	})
	if platform.Constraint(err) != "product_attribute_values_one_typed_column" {
		t.Errorf("an unknown enum option: %v", err)
	}
}

// A draft goes live only with a variant and every required attribute; when it cannot, the reasons
// come back in the same round trip (an If that reads them only then), and fixing it in a
// transaction makes it live.
func TestActivationNeedsVariantsAndRequiredAttributes(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	app, turns := d.PlatformCounting(t, platform.RoleApp)
	ctx := context.Background()

	activate := func(id int64) (bool, []catalog.ActivationBlocker) {
		var a *catalog.Activation
		if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
			a = catalog.In(p, tn.ID).Activate(id)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		ok, blockers, err := a.Result()
		if err != nil {
			t.Fatal(err)
		}
		return ok, blockers
	}
	activate(tn.DraftNoVariant) // warm
	before := turns.Count()
	ok, blockers := activate(tn.DraftMissingAttribute)
	if got := turns.Count() - before; got != 1 {
		t.Errorf("activation with its fallback read took %d round trips, want 1", got)
	}
	var kinds []string
	for _, b := range blockers {
		kinds = append(kinds, b.Kind+":"+b.Detail)
	}
	if ok || !slices.Equal(kinds, []string{"attribute:memory_gb", "attribute:processor"}) {
		t.Fatalf("missing-attribute draft: activated=%v blockers=%v", ok, kinds)
	}
	if ok, blockers := activate(tn.DraftNoVariant); ok || len(blockers) != 1 ||
		blockers[0].Kind != "variant" {
		t.Fatalf("variantless draft: activated=%v blockers=%v", ok, blockers)
	}

	// the draft is the last one of the category
	slug := tn.ByCategory["laptops"][len(tn.ByCategory["laptops"])-1]
	if err := app.Write(ctx, tn.ID, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tn.ID)
		c.SetAttributes([]catalog.AttributeValueInput{
			{ProductSlug: slug, Key: "memory_gb", Int: ptr(int64(16))}, {
				ProductSlug: slug, Key: "processor", Option: ptr("m-class-8")},
		}).AssertRows(2)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if ok, blockers := activate(tn.DraftMissingAttribute); !ok || blockers != nil {
		t.Fatalf("after fixing it: activated=%v blockers=%v", ok, blockers)
	}
	if ok, _ := activate(tn.DraftMissingAttribute); ok {
		t.Fatal("an active product was activated again")
	}
}

// Product relations form a graph: symmetric kinds are stored once, traversal terminates on cycles,
// bundles explode into their leaf components with multiplied quantities.
func TestRelationGraph(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	app := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	laptops, monitors, keyboards := tn.ByCategory["laptops"], tn.ByCategory["monitors"],
		tn.ByCategory["keyboards"]
	bundles := tn.ByCategory["bundles"] // starter, pro, duo
	id := func(slug string) int64 { return tn.Products[slug] }

	var related *runtime.SliceFuture[catalog.Related]
	var near, far *runtime.SliceFuture[catalog.Reachable]
	var bom *runtime.SliceFuture[catalog.BundleComponent]
	read(t, app, tn.ID, func(c catalog.Ops) {
		related = c.Related(id(laptops[1]), catalog.AccessoryTo, catalog.CompatibleWith,
			catalog.ReplacementFor, catalog.SubstituteFor)
		near = c.Neighbourhood(id(laptops[0]), 1, catalog.ReplacementFor, catalog.SubstituteFor,
			catalog.CompatibleWith, catalog.AccessoryTo)
		far = c.Neighbourhood(id(laptops[0]), 6, catalog.ReplacementFor, catalog.SubstituteFor,
			catalog.CompatibleWith, catalog.AccessoryTo)
		bom = c.BundleComponents(id(bundles[1]))
	})

	got := map[string]string{} // slug -> relation/direction
	for _, r := range ok(t, related.Get) {
		got[r.Slug] = r.Relation + "/" + r.Direction
	}
	for slug, want := range map[string]string{
		// the keyboard is an accessory to this laptop
		keyboards[1%len(keyboards)]: "accessory_to/in",
		// symmetric: stored with the smaller id first
		monitors[1%len(monitors)]: "compatible_with/in",
		laptops[0]:                "replacement_for/out", // this laptop replaces laptops[0]
	} {
		if got[slug] != want && !(want == "compatible_with/in" &&
			got[slug] == "compatible_with/out") {
			t.Errorf("relation to %s = %q, want %q (all: %v)", slug, got[slug], want, got)
		}
	}

	n1, n6 := ok(t, near.Get), ok(t, far.Get)
	if n1[0].ProductID != id(laptops[0]) || n1[0].Depth != 0 {
		t.Errorf("the walk does not start at its root: %+v", n1[0])
	}
	seen := map[int64]bool{}
	for _, r := range n6 {
		if seen[r.ProductID] {
			t.Errorf("product %s reached twice", r.Slug)
		}
		seen[r.ProductID] = true
	}
	if len(n6) <= len(n1) || n1[len(n1)-1].Depth != 1 {
		t.Errorf("neighbourhood: %d products within 1 hop, %d within 6", len(n1), len(n6))
	}

	// pro = starter (laptop 0, monitor 0, keyboard 0) + 2 x monitor 1
	want := map[string]int64{laptops[0]: 1, keyboards[0]: 1}
	want[monitors[0]]++
	want[monitors[1%len(monitors)]] += 2
	got2 := map[string]int64{}
	for _, c := range ok(t, bom.Get) {
		got2[c.Slug] = c.Quantity
	}
	if fmt.Sprint(got2) != fmt.Sprint(want) {
		t.Errorf("bundle components = %v, want %v", got2, want)
	}

	// The constraints behind it (the control plane bypasses row-level security: only constraints
	// can refuse).
	try := func(want, stmt string, args ...any) {
		t.Helper()
		_, err := op.Exec(stmt, args...)
		if got := platform.Constraint(err); got != want {
			t.Errorf("constraint %q (%v), want %q", got, err, want)
		}
	}
	a, b := id(laptops[0]), id(laptops[1])
	const ins = `INSERT INTO catalog.product_relations (tenant_id, from_product_id, to_product_id,
		relation, quantity) VALUES ($1, $2, $3, $4, $5)`
	try("product_relations_no_self_loop", ins, int64(tn.ID), a, a, "accessory_to", nil)
	try("product_relations_symmetric_once", ins, int64(tn.ID), max(a, b), min(a, b),
		"substitute_for", nil)
	try("product_relations_quantity", ins, int64(tn.ID), a, b, "part_of_bundle", nil)
	try("product_relations_quantity", ins, int64(tn.ID), a, b, "accessory_to", 2)
	try("product_relations_relation_check", ins, int64(tn.ID), a, b, "likes", nil)
}

// Keyset pagination returns exactly the oracle's rows, in order, across pages, for every filter and
// both orders.
func TestSearchPagesMatchTheOracle(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	app := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)
	laptopTree := catalog.CategorySubtree(tn.ID, tn.Categories["computers"])

	cases := []struct {
		name   string
		filter catalog.SearchFilter
		oracle string // SELECT slug ... WHERE the same condition, written without sqlgen
		args   []any
	}{
		{"everything", catalog.SearchFilter{}, `TRUE`, nil},
		{"brand", catalog.SearchFilter{Brand: "nordlux"}, `b.slug = $2`, []any{"nordlux"}},
		{"text", catalog.SearchFilter{Text: "ultra"},
			`p.search @@ websearch_to_tsquery('simple', $2)`, []any{"ultra"}},
		{"category subtree", catalog.SearchFilter{Categories: &laptopTree},
			`p.category_id IN (SELECT id FROM catalog.categories WHERE slug IN ('computers',
				'laptops', 'monitors'))`, nil},
		{"enum option", catalog.SearchFilter{OptionKey: "processor", OptionValue: "x86-i7"},
			`EXISTS (SELECT 1 FROM catalog.product_attribute_values v JOIN catalog.attribute_options
				o ON o.tenant_id = v.tenant_id AND o.id = v.option_id
				WHERE v.tenant_id = p.tenant_id AND v.product_id = p.id AND o.value = $2)`,
			[]any{"x86-i7"}},
		{"brand and category", catalog.SearchFilter{Brand: "helix", Categories: &laptopTree},
			`b.slug = $2 AND p.category_id IN (SELECT id FROM catalog.categories
				WHERE slug IN ('computers', 'laptops', 'monitors'))`, []any{"helix"}},
	}
	for _, tc := range cases {
		for _, order := range []struct {
			name string
			sort catalog.SearchSort
			sql  string
		}{{"asc", catalog.TitleAsc, "p.title, p.id"}, {"desc", catalog.TitleDesc,
			"p.title DESC, p.id DESC"}} {
			t.Run(tc.name+"/"+order.name, func(t *testing.T) {
				var want []string
				rows, err := op.Query(
					`SELECT p.slug FROM catalog.products p LEFT JOIN catalog.brands b
						ON b.tenant_id = p.tenant_id AND b.id = p.brand_id
					WHERE p.tenant_id = $1 AND p.status = 'active' AND (`+tc.oracle+`) ORDER BY `+
						order.sql, append([]any{int64(tn.ID)}, tc.args...)...)
				if err != nil {
					t.Fatal(err)
				}
				for rows.Next() {
					var s string
					rows.Scan(&s)
					want = append(want, s)
				}
				rows.Close()
				if len(want) == 0 {
					t.Fatal("the oracle found nothing: the case tests nothing")
				}

				var got []string
				var cursor catalog.SearchCursor
				for pages := 0; ; pages++ {
					var f *runtime.SliceFuture[catalog.ProductHit]
					read(t, app, tn.ID, func(c catalog.Ops) {
						f = c.Search(tc.filter, order.sort, cursor, 7)
					})
					hits := ok(t, f.Get)
					for _, h := range hits {
						got = append(got, h.Slug)
					}
					if len(hits) < 7 {
						break
					}
					if pages > 100 {
						t.Fatal("pagination does not end")
					}
					cursor = catalog.NextCursor(hits[len(hits)-1], order.sort)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("paged %d rows, oracle %d:\n got %v\nwant %v", len(got), len(want),
						got, want)
				}
			})
		}
	}
}

// Export streams every product in constant memory, and a consumer that stops early releases the
// transaction.
func TestExportStreamsProducts(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	app := d.Platform(t, platform.RoleApp)
	mod := catalog.New(app.SQL())
	defer mod.Close()
	ctx := context.Background()

	count, withAttrs := 0, 0
	if err := app.ReadTx(ctx, tn.ID, func(tx *sql.Tx) error {
		for row, err := range mod.ExportProducts(ctx, tx, tn.ID) {
			if err != nil {
				return err
			}
			var attrs map[string]string
			if err := json.Unmarshal(row.Attributes, &attrs); err != nil {
				return err
			}
			count++
			if len(attrs) > 0 {
				withAttrs++
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != len(tn.Products) || withAttrs < count-10 {
		t.Fatalf("exported %d products (%d with attributes), want %d", count, withAttrs,
			len(tn.Products))
	}

	seen := 0
	if err := app.ReadTx(ctx, tn.ID, func(tx *sql.Tx) error {
		for _, err := range mod.ExportProducts(ctx, tx, tn.ID) {
			if err != nil {
				return err
			}
			if seen++; seen == 5 {
				break
			}
		}
		return nil
	}); err != nil || seen != 5 {
		t.Fatalf("stopping early: seen %d, %v", seen, err)
	}
}

// Imports are keyed by slug: running one again changes nothing and returns the same ids.
func TestImportsAreIdempotent(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	run := func() []catalog.ProductRef {
		var f *runtime.SliceFuture[catalog.ProductRef]
		if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
			c := catalog.In(p, tenant)
			c.UpsertBrands([]catalog.BrandInput{{Slug: "acme", Name: "Acme"}}).AssertRows(1)
			c.UpsertCategories([]catalog.CategoryInput{{Slug: "tools", Name: "Tools"}}).AssertRows(
				1)
			f = c.ImportProducts([]catalog.ProductInput{
				{Slug: "hammer", Title: "Hammer", BrandSlug: ptr("acme"), CategorySlug: "tools"},
				{Slug: "saw", Title: "Saw", CategorySlug: "tools"},
			}).AssertRows(2)
			// A product in a category that does not exist is skipped by the join, and the assertion
			// says so.
			c.ImportProducts([]catalog.ProductInput{
				{Slug: "ghost", Title: "Ghost", CategorySlug: "nowhere"}}).AssertRows(0)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rows := ok(t, f.Get)
		slices.SortFunc(rows, func(a, b catalog.ProductRef) int { return int(a.ID - b.ID) })
		return rows
	}
	first, second := run(), run()
	if !slices.Equal(first, second) || len(first) != 2 {
		t.Fatalf("second import: %v, first: %v", second, first)
	}
}

// Rows keep to their marketplace: one tenant's catalog is invisible to another, and a product
// cannot be filed in another tenant's category, with or without row-level security.
func TestCatalogIsolation(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ts := d.Seeded(t)
	a, b := ts[0], ts[1]
	app := d.Platform(t, platform.RoleApp)
	op := d.Open(t, platform.RoleOperator, false)

	var mine, theirs *runtime.SliceFuture[catalog.Category]
	read(t, app, a.ID, func(c catalog.Ops) { mine = c.Children(nil) })
	if got := ok(t, mine.Get); len(got) != 4 {
		t.Fatalf("tenant a sees %d root categories, want its own 4", len(got))
	}
	// Tenant a asks for tenant b's category by id: nothing, because the statement carries a's
	// tenant id and the policy would hide it anyway.
	var node *runtime.SliceFuture[catalog.CategoryNode]
	read(t, app, a.ID, func(c catalog.Ops) {
		node = c.Tree(b.Categories["electronics"])
		theirs = c.Children(ptr(b.Categories["electronics"]))
	})
	if n, k := ok(t, node.Get), ok(t, theirs.Get); len(n) != 0 || len(k) != 0 {
		t.Fatalf("tenant a reads tenant b's categories: %d nodes, %d children", len(n), len(k))
	}

	_, err := op.Exec(
		`INSERT INTO catalog.products (tenant_id, slug, title, category_id) VALUES ($1, 'sneaky',
			'Sneaky', $2)`, int64(a.ID), b.Categories["laptops"])
	if got := platform.Constraint(err); got != "products_tenant_id_category_id_fkey" {
		t.Fatalf("a product in another tenant's category: constraint %q (%v)", got, err)
	}
	_, err = op.Exec(
		`INSERT INTO catalog.variants (tenant_id, product_id, sku) VALUES ($1, $2, 'SNEAKY-1')`,
		int64(a.ID), b.Products[b.ByCategory["laptops"][0]])
	if got := platform.Constraint(err); got != "variants_tenant_id_product_id_fkey" {
		t.Fatalf("a variant of another tenant's product: constraint %q (%v)", got, err)
	}
}

// Variants and images keep their invariants.
func TestVariantAndImageConstraints(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	op := d.Open(t, platform.RoleOperator, false)
	// a product with one variant without colour or size
	pid := tn.Products[tn.ByCategory["tables"][0]]

	try := func(want, stmt string, args ...any) {
		t.Helper()
		_, err := op.Exec(stmt, append([]any{int64(tn.ID), pid}, args...)...)
		if got := platform.Constraint(err); got != want {
			t.Errorf("constraint %q (%v), want %q", got, err, want)
		}
	}
	try("variants_tenant_id_product_id_color_size_key",
		`INSERT INTO catalog.variants (tenant_id, product_id, sku) VALUES ($1, $2, 'SECOND-PLAIN')`)
	try("variants_sku_check",
		`INSERT INTO catalog.variants (tenant_id, product_id, sku, color) VALUES ($1, $2,
			'lower case', 'red')`)
	try("variants_gtin_check",
		`INSERT INTO catalog.variants (tenant_id, product_id, sku, color, gtin) VALUES ($1, $2,
			'BADGTIN', 'red', '12ab')`)
	try("product_images_one_primary",
		`INSERT INTO catalog.product_images (tenant_id, product_id, url, position, is_primary)
			VALUES ($1, $2, 'https://x.test/a.jpg', 90, true), ($1, $2, 'https://x.test/b.jpg', 91,
			true)`)
	try("product_images_url_check",
		`INSERT INTO catalog.product_images (tenant_id, product_id, url, position) VALUES ($1, $2,
			'ftp://x/a.jpg', 92)`)
	try("products_metadata_check",
		`UPDATE catalog.products SET metadata = '[1]' WHERE tenant_id = $1 AND id = $2`)
}
