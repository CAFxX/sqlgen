package catalog_test

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// stmt is a statement with its arguments.
type stmt struct {
	sql  string
	args []any
}

// race runs first in a transaction of the marketplace and, before it ends, second in another one:
// second has to wait for an advisory lock first holds (the test polls the server for it) and runs
// once first has committed. It returns what second answered, its commit included; first must
// succeed.
func race(t *testing.T, d *testpg.DB, tenant platform.TenantID, first, second stmt) error {
	t.Helper()
	ctx := context.Background()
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
	a, b := begin(), begin()
	defer a.Rollback()
	defer b.Rollback()
	var pid int
	if err := b.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, first.sql, first.args...); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		if _, err := b.ExecContext(ctx, second.sql, second.args...); err != nil {
			done <- err
			return
		}
		done <- b.Commit()
	}()
	for waiting := false; !waiting; {
		select {
		case err := <-done:
			t.Fatalf("the second statement did not wait for the first (%v): both would commit", err)
		default:
		}
		if err := pool.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE pid = $1 AND wait_event = 'advisory')`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	return <-done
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
		"bundles_acyclic":             {catalog.BundleCycle, 0},
		"bundles_too_deep":            {catalog.BundleTooDeep, catalog.MaxBundleDepth},
		"bundles_too_wide":            {catalog.BundleTooWide, catalog.MaxBundleLinks},
		"bundles_quantity_too_large":  {catalog.BundleQuantityTooLarge, catalog.MaxBundleQuantity},
		"product_has_too_many_images": {catalog.TooManyImages, catalog.MaxImagesPerProduct},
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

// Bundles within bundles never close a cycle: the database accepts a relation exactly when an
// independent search of the accepted graph says that it closes none, whatever order they come in.
func TestBundlesCannotBecomeCyclic(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	op := d.Open(t, platform.RoleOperator, false)

	const n, attempts = 8, 60
	for seed := range uint64(4) {
		r := rand.New(rand.NewPCG(seed, 9))
		ids := newProducts(t, d, s, n)
		g := parts{} // what was accepted
		var contains func(whole, part int) bool
		contains = func(whole, part int) bool {
			for p := range g[whole] {
				if p == part || contains(p, part) {
					return true
				}
			}
			return false
		}
		accepted, refused := 0, 0
		for range attempts {
			whole, part := r.IntN(n), r.IntN(n)
			if whole == part || g[whole][part] != 0 {
				continue
			}
			// "part is in whole" closes a cycle when whole is in part already
			cycle := contains(part, whole)
			err := parts{whole: {part: 1 + r.Int64N(3)}}.store(op, s.Tenant, ids)
			switch {
			case cycle && boundOf(err) == catalog.BundleCycle:
				refused++
			case !cycle && err == nil:
				g.add(whole, part, 1)
				accepted++
			default:
				t.Fatalf("seed %d: %d in %d, graph %v: closes a cycle %v, error %v", seed, part,
					whole, g, cycle, err)
			}
		}
		if accepted < 5 || refused < 5 {
			t.Errorf("seed %d accepted %d and refused %d: too one-sided", seed, accepted, refused)
		}
	}

	t.Run("through the facade", func(t *testing.T) {
		t.Parallel()
		slug := func(id int64) (slug string) {
			if err := op.QueryRow(`SELECT slug FROM catalog.products WHERE id = $1`,
				id).Scan(&slug); err != nil {
				t.Fatal(err)
			}
			return slug
		}
		a, b := s.Product(t, "A"), s.Product(t, "B")
		s.Relate(t, a, catalog.PartOfBundle, b, 1)
		one := int32(1)
		err := d.Platform(t, platform.RoleApp).Write(context.Background(), s.Tenant,
			func(p *runtime.Pipeline) error {
				catalog.In(p, s.Tenant).ImportRelations([]catalog.RelationInput{{FromSlug: slug(b),
					ToSlug: slug(a), Relation: catalog.PartOfBundle, Quantity: &one}}).AssertRows(1)
				return nil
			})
		if boundOf(err) != catalog.BundleCycle {
			t.Fatalf("closing a cycle: %v", err)
		}
	})

	t.Run("two opposite relations cannot both commit", func(t *testing.T) {
		t.Parallel()
		// "A is in B" and "B is in A" are each fine against what is committed: the second has to
		// wait for the first and then see it.
		a, b := s.Product(t, "A"), s.Product(t, "B")
		const rel = `INSERT INTO catalog.product_relations (tenant_id, from_product_id,
			to_product_id, relation, quantity) VALUES (platform.current_tenant_id(), $1, $2,
			'part_of_bundle', 1)`
		err := race(t, d, s.Tenant, stmt{rel, []any{a, b}}, stmt{rel, []any{b, a}})
		if boundOf(err) != catalog.BundleCycle {
			t.Fatalf("the second relation after the first committed: %v", err)
		}
	})
}

// chain is a graph of links bundles within bundles: product i+1 is in product i.
func chain(links int) (parts, int) {
	g := parts{}
	for i := range links {
		g.add(i, i+1, 1)
	}
	return g, links + 1
}

// A bundle within the bounds is stored and listed; the relation that takes it past a bound is
// refused with the bound, whether the relations come together or one at a time, from the top of the
// graph down or from the bottom up.
func TestBundlesStayWithinTheBounds(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	op := d.Open(t, platform.RoleOperator, false)
	db := d.Platform(t, platform.RoleApp)

	wide := func(links int) (parts, int) {
		g := parts{}
		for i := range links {
			g.add(0, i+1, 1)
		}
		return g, links + 1
	}
	// two ways to one component, whose quantities add up to quantity
	many := func(quantity int64) (parts, int) {
		g := parts{}
		g.add(0, 1, 1000)
		g.add(1, 2, (quantity-1)/1000)
		g.add(0, 2, quantity-(quantity-1)/1000*1000)
		return g, 3
	}
	type graph func() (parts, int)
	for name, tc := range map[string]struct {
		graph graph
		past  catalog.Bound // the bound the graph passes; 0 for a graph within them
		limit int64
	}{
		"deepest": {func() (parts, int) { return chain(catalog.MaxBundleDepth) }, 0, 0},
		"widest":  {func() (parts, int) { return wide(catalog.MaxBundleLinks) }, 0, 0},
		"most":    {func() (parts, int) { return many(catalog.MaxBundleQuantity) }, 0, 0},
		"too deep": {func() (parts, int) { return chain(catalog.MaxBundleDepth + 1) },
			catalog.BundleTooDeep, catalog.MaxBundleDepth},
		"too wide": {func() (parts, int) { return wide(catalog.MaxBundleLinks + 1) },
			catalog.BundleTooWide, catalog.MaxBundleLinks},
		"too many": {func() (parts, int) { return many(catalog.MaxBundleQuantity + 1) },
			catalog.BundleQuantityTooLarge, catalog.MaxBundleQuantity},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g, n := tc.graph()
			refusedWith := func(err error) bool {
				b, ok := catalog.AsBoundError(err)
				return ok && b.Bound == tc.past && b.Limit == tc.limit
			}
			ids := newProducts(t, d, s, n)
			err := g.store(op, s.Tenant, ids)
			switch {
			case tc.past == 0 && err != nil:
				t.Fatalf("together: %v", err)
			case tc.past != 0 && !refusedWith(err):
				t.Fatalf("together: %v, want the bound %v", err, tc.past)
			case tc.past == 0 && contents(t, db, s.Tenant, ids[0])[0].OverBounds:
				t.Errorf("a bundle stored within the bounds is over those of the read side")
			}

			// all relations but one, then the one alone: whichever is last completes the graph, and
			// only the last passes the bound
			var edges [][2]int
			for whole, of := range g {
				for part := range of {
					edges = append(edges, [2]int{whole, part})
				}
			}
			slices.SortFunc(edges, func(a, b [2]int) int {
				return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
			})
			for _, bottomUp := range []bool{false, true} {
				if bottomUp {
					slices.Reverse(edges)
				}
				ids := newProducts(t, d, s, n)
				rest, last := edges[:len(edges)-1], edges[len(edges)-1]
				together := parts{}
				for _, e := range rest {
					together.add(e[0], e[1], g[e[0]][e[1]])
				}
				if err := together.store(op, s.Tenant, ids); err != nil {
					t.Fatalf("all but the last relation (bottom up %v): %v", bottomUp, err)
				}
				err := parts{last[0]: {last[1]: g[last[0]][last[1]]}}.store(op, s.Tenant, ids)
				if (err != nil) != (tc.past != 0) || err != nil && !refusedWith(err) {
					t.Fatalf("the last relation (bottom up %v): %v", bottomUp, err)
				}
			}
		})
	}

	// A relation joins the bundles below and above it: it passes the bound when the levels of both
	// together do, though neither does by itself.
	t.Run("joining two chains counts the levels of both", func(t *testing.T) {
		t.Parallel()
		const max = catalog.MaxBundleDepth
		for _, tc := range []struct{ above, below int }{
			{16, max - 17}, {16, max - 16}, {0, max - 1}, {0, max}, {max - 1, 0}, {max, 0},
		} {
			top, nt := chain(tc.above)
			bottom, nb := chain(tc.below)
			ids := newProducts(t, d, s, nt+nb)
			if err := top.store(op, s.Tenant, ids[:nt]); err != nil {
				t.Fatal(err)
			}
			if err := bottom.store(op, s.Tenant, ids[nt:]); err != nil {
				t.Fatal(err)
			}
			// the first product of the lower chain goes into the last of the upper one
			err := parts{nt - 1: {nt: 1}}.store(op, s.Tenant, ids)
			if want := tc.above+tc.below+1 <= max; want != (err == nil) ||
				!want && boundOf(err) != catalog.BundleTooDeep {
				t.Errorf("chains of %d and %d links joined: %v", tc.above, tc.below, err)
			}
		}
	})
}

// The size of a product is bounded: up to the limit a write is accepted, past it refused with the
// bound; one product's room is not another's; and of two writers racing for the last place exactly
// one gets it.
func TestProductSizeIsBounded(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	op := d.Open(t, platform.RoleOperator, false)

	// Attribute definitions to give values for: one beyond the limit, all applying to the
	// shop's category.
	for i := 0; i <= catalog.MaxAttributesPerProduct; i++ {
		s.Exec(t, `INSERT INTO catalog.attribute_definitions (tenant_id, category_id, key, label,
				value_type) VALUES ($1, $2, $3, 'A', 'text')`, s.Tenant, s.Category,
			fmt.Sprintf("size_%03d", i))
	}
	// add adds n rows of a kind to a product; every call adds rows that no earlier one did
	kinds := map[string]struct {
		bound catalog.Bound
		limit int
		add   string // $1 tenant, $2 product, $3 how many
	}{
		"variants": {catalog.TooManyVariants, catalog.MaxVariantsPerProduct,
			`INSERT INTO catalog.variants (tenant_id, product_id, sku, size)
			SELECT $1, $2, k, k FROM (SELECT upper(replace(gen_random_uuid()::text, '-', '')) AS k
				FROM generate_series(1, $3::int)) AS x`},
		"images": {catalog.TooManyImages, catalog.MaxImagesPerProduct,
			`INSERT INTO catalog.product_images (tenant_id, product_id, url, position)
			SELECT $1, $2, 'https://img.example/' || n, n + (SELECT coalesce(max(position) + 1, 0)
				FROM catalog.product_images WHERE tenant_id = $1 AND product_id = $2)
			FROM generate_series(1, $3::int) AS n`},
		"attribute values": {catalog.TooManyAttributes, catalog.MaxAttributesPerProduct,
			`INSERT INTO catalog.product_attribute_values (tenant_id, product_id, attribute_id,
				value_type, text_value)
			SELECT $1, $2, a.id, 'text', 'x' FROM catalog.attribute_definitions a
			WHERE a.tenant_id = $1 AND NOT EXISTS (SELECT 1 FROM catalog.product_attribute_values v
				WHERE v.tenant_id = $1 AND v.product_id = $2 AND v.attribute_id = a.id)
			ORDER BY a.id LIMIT $3::int`},
	}
	for name, k := range kinds {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			add := func(product int64, n int) error {
				_, err := op.Exec(k.add, int64(s.Tenant), product, n)
				return err
			}
			product := s.Product(t, "Sized") // no variant, image or attribute value yet
			if err := add(product, k.limit); err != nil {
				t.Fatalf("up to the limit: %v", err)
			}
			if b, ok := catalog.AsBoundError(add(product, 1)); !ok || b.Bound != k.bound ||
				b.Limit != int64(k.limit) {
				t.Fatalf("one past the limit: %v, %v", b, ok)
			}
			if err := add(s.Product(t, "Other"), 1); err != nil {
				t.Fatalf("the limit of one product is not another's: %v", err)
			}
		})
	}

	t.Run("two writers of the last place", func(t *testing.T) {
		t.Parallel()
		product := s.Product(t, "Nearly full")
		if _, err := op.Exec(kinds["variants"].add, int64(s.Tenant), product,
			catalog.MaxVariantsPerProduct-1); err != nil {
			t.Fatal(err)
		}
		one := `INSERT INTO catalog.variants (tenant_id, product_id, sku, size)
			VALUES (platform.current_tenant_id(), $1, $2, $2)`
		err := race(t, d, s.Tenant, stmt{one, []any{product, "LAST1"}},
			stmt{one, []any{product, "LAST2"}})
		if boundOf(err) != catalog.TooManyVariants {
			t.Fatalf("the second writer of the last place: %v", err)
		}
		var n int
		op.QueryRow(`SELECT count(*) FROM catalog.variants WHERE product_id = $1`,
			product).Scan(&n)
		if n != catalog.MaxVariantsPerProduct {
			t.Errorf("%d variants, want %d", n, catalog.MaxVariantsPerProduct)
		}
	})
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
