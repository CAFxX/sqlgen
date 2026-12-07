package catalog_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog/internal/catalogdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// ---- The guards of the bundle graph ----

// graph is a marketplace of n products, g0 ... g(n-1), to put into bundles through the module's
// statements, as the application does.
type graph struct {
	d     *testpg.DB
	s     *testpg.Shop
	app   *platform.DB
	op    *sql.DB
	ids   []int64
	slugs []string
}

func newGraph(t *testing.T, n int) *graph {
	t.Helper()
	return newGraphIn(t, testpg.Get(t), n)
}

// newGraphIn is newGraph in the database d.
func newGraphIn(t *testing.T, d *testpg.DB, n int) *graph {
	t.Helper()
	g := &graph{d: d, s: d.NewShop(t), app: d.Platform(t, platform.RoleApp)}
	g.op = g.s.DB()
	rows, err := g.op.Query(`INSERT INTO catalog.products (tenant_id, slug, title, category_id,
			status) SELECT $1, 'g' || i, 'Part', $2, 'active' FROM generate_series(0, $3 - 1) i
		RETURNING id, slug`, int64(g.s.Tenant), g.s.Category, n)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	byIndex := make([]int64, n)
	for rows.Next() {
		var id int64
		var slug string
		var i int
		if err := rows.Scan(&id, &slug); err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Sscanf(slug, "g%d", &i); err != nil {
			t.Fatal(err)
		}
		byIndex[i] = id
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	g.ids = byIndex
	for i := range n {
		g.slugs = append(g.slugs, fmt.Sprint("g", i))
	}
	return g
}

// edge says that product part goes into the bundle whole, qty times.
type edge struct {
	whole, part int
	qty         int32
}

func (g *graph) relations(es []edge) []catalog.RelationInput {
	var in []catalog.RelationInput
	for _, e := range es {
		in = append(in, catalog.RelationInput{FromSlug: g.slugs[e.part], ToSlug: g.slugs[e.whole],
			Relation: catalog.PartOfBundle, Quantity: ptr(e.qty)})
	}
	return in
}

// put writes the edges as one write pipeline of the application.
func (g *graph) put(es ...edge) error {
	if len(es) == 0 {
		return nil
	}
	return g.app.Write(context.Background(), g.s.Tenant, func(p *runtime.Pipeline) error {
		_, err := catalog.In(p, g.s.Tenant).ImportRelations(g.relations(es))
		return err
	})
}

// stored is the edges of bundles in the database, as whole -> part -> quantity.
func (g *graph) stored(t *testing.T) map[[2]int]int32 {
	t.Helper()
	index := map[int64]int{}
	for i, id := range g.ids {
		index[id] = i
	}
	rows, err := g.op.Query(`SELECT from_product_id, to_product_id, quantity
		FROM catalog.product_relations WHERE tenant_id = $1 AND relation = 'part_of_bundle'`,
		int64(g.s.Tenant))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[[2]int]int32{}
	for rows.Next() {
		var part, whole int64
		var qty int32
		if err := rows.Scan(&part, &whole, &qty); err != nil {
			t.Fatal(err)
		}
		got[[2]int{index[whole], index[part]}] = qty
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

// refusedAs fails the test unless err is the refusal of the bound.
func refusedAs(t *testing.T, what string, err error, want catalog.Bound) {
	t.Helper()
	if got := boundOf(err); got != want {
		t.Errorf("%s: %v (bound %d, want %d)", what, err, got, want)
	}
}

// chain is the edges that make g(from+1) a bundle of g(from), ... up to g(to).
func chain(from, to int) (es []edge) {
	for i := from; i < to; i++ {
		es = append(es, edge{whole: i + 1, part: i, qty: 1})
	}
	return es
}

// An edge that would close a cycle of any length is refused, alone or among the edges of a
// batch, and a refusal stores nothing of the batch.
func TestBundleCyclesAreRefused(t *testing.T) {
	t.Parallel()
	for _, n := range []int{1, 2, 3, 10, 31} {
		t.Run(fmt.Sprint("length ", n), func(t *testing.T) {
			t.Parallel()
			g := newGraph(t, n+2)
			// the chain g0 in g1 in ... in g(n-1), and the edge that closes it
			closing := edge{whole: 0, part: n - 1, qty: 1}
			if n > 1 {
				if err := g.put(chain(0, n-1)...); err != nil {
					t.Fatalf("the chain: %v", err)
				}
			}
			before := g.stored(t)
			refusedAs(t, "closing the cycle", g.put(closing), catalog.BundleCycle)
			// the same edge among others that are fine
			refusedAs(t, "closing it in a batch", g.put(edge{whole: n + 1, part: n, qty: 1},
				closing), catalog.BundleCycle)
			if got := g.stored(t); fmt.Sprint(got) != fmt.Sprint(before) {
				t.Errorf("a refusal stored edges: %v, was %v", got, before)
			}
			if n > 1 { // the whole cycle at once, in a graph that has none yet
				h := newGraph(t, n)
				all := append(chain(0, n-1), closing)
				refusedAs(t, "a whole cycle in one batch", h.put(all...), catalog.BundleCycle)
				if got := h.stored(t); len(got) != 0 {
					t.Errorf("a refused batch stored %v", got)
				}
			}
		})
	}
}

// Without a cycle every way of putting bundles in bundles is allowed: shared parts, diamonds,
// and edges given in any order.
func TestSharedPartsAreNotCycles(t *testing.T) {
	t.Parallel()
	g := newGraph(t, 5)
	// g4 holds g2 and g3, which both hold g1, which holds g0
	diamond := []edge{{whole: 1, part: 0, qty: 2}, {whole: 2, part: 1, qty: 1},
		{whole: 3, part: 1, qty: 3}, {whole: 4, part: 2, qty: 1}, {whole: 4, part: 3, qty: 1}}
	for i := len(diamond) - 1; i >= 0; i-- {
		if err := g.put(diamond[i]); err != nil {
			t.Fatalf("edge %v: %v", diamond[i], err)
		}
	}
	got := contents(t, g.app, g.s.Tenant, g.ids[4])[0]
	if got.OverBounds || quantities(got)[g.ids[0]] != 8 {
		t.Errorf("the diamond holds %v (over bounds %v), want 8 of g0", quantities(got),
			got.OverBounds)
	}
}

// Of the writes of a random sequence of batches, the ones that leave no cycle are stored whole and
// the ones that would are refused whole: against the model of the graph kept in Go.
func TestBundleWritesFollowTheModel(t *testing.T) {
	t.Parallel()
	const products = 8
	for seed := uint64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 99))
			g := newGraph(t, products)
			model := map[[2]int]int32{}
			for step := range 40 {
				var batch []edge
				for range 1 + r.IntN(3) {
					whole, part := r.IntN(products), r.IntN(products)
					if whole != part {
						batch = append(batch, edge{whole, part, int32(1 + r.IntN(3))})
					}
				}
				if len(batch) == 0 {
					continue
				}
				next := map[[2]int]int32{}
				for k, v := range model {
					next[k] = v
				}
				for _, e := range batch {
					if _, ok := next[[2]int{e.whole, e.part}]; !ok {
						next[[2]int{e.whole, e.part}] = e.qty
					}
				}
				err := g.put(batch...)
				if hasCycle(next, products) {
					refusedAs(t, fmt.Sprint("step ", step), err, catalog.BundleCycle)
				} else if err != nil {
					t.Fatalf("step %d, %v: %v", step, batch, err)
				} else {
					model = next
				}
				if got := g.stored(t); fmt.Sprint(got) != fmt.Sprint(model) {
					t.Fatalf("step %d: stored %v, model %v", step, got, model)
				}
			}
			// whatever was accepted reads back within its bounds
			for i, c := range contents(t, g.app, g.s.Tenant, g.ids...) {
				if c.OverBounds {
					t.Errorf("g%d is over its bounds", i)
				}
			}
		})
	}
}

// hasCycle says whether the graph (whole -> part) has a cycle, by depth-first search.
func hasCycle(edges map[[2]int]int32, n int) bool {
	next := make([][]int, n)
	for e := range edges {
		next[e[0]] = append(next[e[0]], e[1])
	}
	state := make([]int, n) // 0 new, 1 on the path, 2 done
	var visit func(int) bool
	visit = func(v int) bool {
		state[v] = 1
		for _, w := range next[v] {
			if state[w] == 1 || state[w] == 0 && visit(w) {
				return true
			}
		}
		state[v] = 2
		return false
	}
	for v := range n {
		if state[v] == 0 && visit(v) {
			return true
		}
	}
	return false
}

// putAll writes the edges in calls of what one may write at most.
func (g *graph) putAll(es []edge) error {
	for len(es) > 0 {
		n := min(len(es), catalog.MaxBundleEdgesPerImport)
		if err := g.put(es[:n]...); err != nil {
			return err
		}
		es = es[n:]
	}
	return nil
}

// wide is n components, g1 ... gn, of the bundle g0.
func wide(n int) (es []edge) {
	for i := 1; i <= n; i++ {
		es = append(es, edge{whole: 0, part: i, qty: 1})
	}
	return es
}

// Each bound of the expansion that a read applies is a bound of the write: a bundle at it is
// stored and read in full, and one edge past it (after the one at it), in the bundle written or
// in one that contains it,
// is refused and stores nothing.
func TestBundlesAreStoredWithinTheBoundsOfTheirExpansion(t *testing.T) {
	t.Parallel()
	const (
		k      = (catalog.MaxBundleQuantity - 1) / 1000 // of g2 in g1, a thousand g1 in g0
		direct = catalog.MaxBundleQuantity - k*1000     // the rest of the quantity, direct
	)
	for _, tc := range []struct {
		name string
		n    int    // products
		top  int    // the bundle to read back
		base []edge // stored, and within the bounds
		last edge   // the edge at the bound, and the same one past it
		over edge
	}{
		{"depth", catalog.MaxBundleDepth + 3, catalog.MaxBundleDepth,
			chain(0, catalog.MaxBundleDepth-1),
			edge{whole: catalog.MaxBundleDepth, part: catalog.MaxBundleDepth - 1, qty: 1},
			edge{whole: catalog.MaxBundleDepth + 1, part: catalog.MaxBundleDepth, qty: 1}},
		// two chains of bundles (g0 to g16, g20 to g36); the bundle that passes the depth is the
		// second's top, which contains the bundle that the edge writes (g20)
		{"depth, above the bundle written", 40, 36, append(chain(0, 16), chain(20, 36)...),
			edge{whole: 20, part: 15, qty: 1}, edge{whole: 20, part: 16, qty: 1}},
		{"width", catalog.MaxBundleLinks + 2, 0, wide(catalog.MaxBundleLinks - 1),
			edge{whole: 0, part: catalog.MaxBundleLinks, qty: 1},
			edge{whole: 0, part: catalog.MaxBundleLinks + 1, qty: 1}},
		// g0 has 500 components and the bundle g501, which has 499, so 1000 links
		{"width, above the bundle written", 1003, 0, append(append(wide(500),
			edge{whole: 0, part: 501, qty: 1}), members(501, 502, 498)...),
			edge{whole: 501, part: 1000, qty: 1}, edge{whole: 501, part: 1001, qty: 1}},
		// g2 is in g0 a thousand times k and `direct` times, which is the bound; one more g2 comes
		// with g3, which is not in g0 yet
		{"quantity", 4, 0, []edge{{whole: 0, part: 1, qty: 1000}, {whole: 1, part: 2, qty: k},
			{whole: 3, part: 2, qty: 1}},
			edge{whole: 0, part: 2, qty: direct}, edge{whole: 0, part: 3, qty: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			at := newGraph(t, tc.n)
			if err := at.putAll(tc.base); err != nil {
				t.Fatalf("what is within the bounds: %v", err)
			}
			if err := at.put(tc.last); err != nil {
				t.Fatalf("an edge at the bound: %v", err)
			}
			if c := contents(t, at.app, at.s.Tenant, at.ids[tc.top])[0]; c.OverBounds {
				t.Errorf("the bundle written at the bounds reads as over them")
			}

			past := newGraph(t, tc.n)
			if err := past.putAll(tc.base); err != nil {
				t.Fatal(err)
			}
			if err := past.put(tc.last); err != nil {
				t.Fatal(err)
			}
			before := past.stored(t)
			refusedAs(t, "an edge past the bound", past.put(tc.over), catalog.BundleOverBounds)
			if got := past.stored(t); fmt.Sprint(got) != fmt.Sprint(before) {
				t.Errorf("a refusal stored edges (%d, were %d)", len(got), len(before))
			}
		})
	}
}

// members is n components of the bundle whole: from, from+1, ...
func members(whole, from, n int) (es []edge) {
	for i := range n {
		es = append(es, edge{whole: whole, part: from + i, qty: 1})
	}
	return es
}

// queue is the writes of the edges as the operations that race queues.
func (g *graph) queue(t *testing.T, es ...edge) func(catalog.Ops) {
	return func(c catalog.Ops) {
		if _, err := c.ImportRelations(g.relations(es)); err != nil {
			t.Errorf("queueing %v: %v", es, err)
		}
	}
}

// race runs the first operations in a transaction that stays open, then the second's in another
// one, which must wait for the first (they take the tenant's bundle-graph lock): the first is
// committed then, and race returns what became of the second. The first's transaction is held
// between the module's own statements and the commit, by flushing a pipeline of the module's
// generated package over it.
func (g *graph) race(t *testing.T, first, second func(catalog.Ops)) error {
	t.Helper()
	return raceOn(t, g.app.SQL(), g.app, g.s.Tenant, first, second)
}

// Two edges that are each fine against what is stored and close a cycle together (the opposite
// edges of two bundles, or the two halves of a longer cycle) are written by transactions that take
// turns: whichever is second waits for the first, then checks against what it committed.
func TestBundleEdgesThatCloseACycleTogetherTakeTurns(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		base        []edge
		first, last edge
	}{
		"opposite edges": {nil, edge{whole: 1, part: 0, qty: 1}, edge{whole: 0, part: 1, qty: 1}},
		"halves of a cycle of four": {chain(0, 2), edge{whole: 3, part: 2, qty: 1},
			edge{whole: 0, part: 3, qty: 1}},
	} {
		for _, reversed := range []bool{false, true} {
			t.Run(fmt.Sprint(name, ", reversed ", reversed), func(t *testing.T) {
				t.Parallel()
				g := newGraph(t, 4)
				if err := g.put(tc.base...); err != nil {
					t.Fatal(err)
				}
				a, b := tc.first, tc.last
				if reversed {
					a, b = b, a
				}
				err := g.race(t, g.queue(t, a), g.queue(t, b))
				refusedAs(t, "the edge that closes the cycle", err, catalog.BundleCycle)
				if got, want := len(g.stored(t)), len(tc.base)+1; got != want {
					t.Errorf("%d edges stored, want %d (only the first)", got, want)
				}
			})
		}
	}
}

// Two writes that each leave their bundles within the bounds and pass the depth together (the
// bundle at the top of both reaches the bottom of both) take turns as well.
func TestBundleEdgesThatPassTheBoundsTogetherTakeTurns(t *testing.T) {
	t.Parallel()
	// three chains of 15 bundles (g0 to g15, g16 to g31, g32 to g47), joined end to start
	base := append(append(chain(0, 15), chain(16, 31)...), chain(32, 47)...)
	xy, yw := edge{whole: 16, part: 15, qty: 1}, edge{whole: 32, part: 31, qty: 1}
	for _, reversed := range []bool{false, true} {
		t.Run(fmt.Sprint("reversed ", reversed), func(t *testing.T) {
			t.Parallel()
			g := newGraph(t, 48)
			if err := g.put(base...); err != nil {
				t.Fatal(err)
			}
			a, b := xy, yw
			if reversed {
				a, b = b, a
			}
			err := g.race(t, g.queue(t, a), g.queue(t, b))
			refusedAs(t, "the edge that passes the depth", err, catalog.BundleOverBounds)
			if got, want := len(g.stored(t)), len(base)+1; got != want {
				t.Errorf("%d edges stored, want %d (only the first)", got, want)
			}
		})
	}
}

// The guards rely on seeing the changes of the writer they waited for, which only READ COMMITTED
// gives: under any other isolation level the write is refused, whatever it is. The same operations
// flushed over a transaction of each level.
func TestBundleWritesRefuseSnapshotIsolation(t *testing.T) {
	t.Parallel()
	g := newGraph(t, 2)
	pool := g.app.SQL()
	for name, level := range map[string]sql.IsolationLevel{"read committed": sql.LevelReadCommitted,
		"repeatable read": sql.LevelRepeatableRead, "serializable": sql.LevelSerializable} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx, _ := testpg.BeginScoped(t, pool, g.s.Tenant, &sql.TxOptions{Isolation: level})
			pl := catalogdb.New(pool).WithTx(tx).Pipeline(context.Background())
			g.queue(t, edge{whole: 1, part: 0, qty: 1})(catalog.In(pl.Runtime(), g.s.Tenant))
			err := pl.Flush()
			refused := catalog.Violated(err) == catalog.RuleReadCommitted
			if want := level != sql.LevelReadCommitted; refused != want || !want && err != nil {
				t.Errorf("the write under %s: %v", name, err)
			}
		})
	}
}

// A bundle that a write adds to and the bundles that contain it, however deep, are at most
// MaxBundleContainers in all.
func TestBundleContainersAreBounded(t *testing.T) {
	t.Parallel()
	for _, containers := range []int{catalog.MaxBundleContainers - 1, catalog.MaxBundleContainers} {
		g := newGraph(t, containers+2)
		// g0 is part of g1 to g(containers), written as the owner would (no counters); g(n-1) is
		// to be added to it
		g.s.Exec(t, `INSERT INTO catalog.product_relations (tenant_id, from_product_id,
				to_product_id, relation, quantity)
			SELECT $1, $2, id, 'part_of_bundle', 1 FROM unnest($3::bigint[]) AS u(id)`,
			g.s.Tenant, g.ids[0], g.ids[1:containers+1])
		err := g.put(edge{whole: 0, part: containers + 1, qty: 1})
		if containers < catalog.MaxBundleContainers {
			if err != nil {
				t.Errorf("a bundle in %d bundles: %v", containers, err)
			}
			continue
		}
		refusedAs(t, fmt.Sprint("a bundle in ", containers, " bundles"), err,
			catalog.TooManyContainers)
	}
}

// linkSample is what the planner has sampled of the bundle links when it plans the guards: those
// of the marketplace under test (before is nil), or only those that another marketplace had before
// it was filled.
type linkSample struct {
	name   string
	before func(t *testing.T, g *graph) // fills the other marketplace, of 301 products
}

var (
	ownLinks = linkSample{name: "its own links"}
	// one link: it seems that there is one row to find, whatever index finds it
	oneLink = linkSample{"one link", func(t *testing.T, g *graph) {
		g.rawEdges(t, inBundles(1))
	}}
	// every link goes out of one product: it seems that the product of a link narrows nothing
	oneComponent = linkSample{"links of one component", func(t *testing.T, g *graph) {
		g.rawEdges(t, inBundles(300))
	}}
	// no link is of a bundle, and every link goes into one product: it seems that the links of
	// bundles are none, and that few steps through the products they go into find them all
	accessoriesOnly = linkSample{"accessories only", func(t *testing.T, g *graph) {
		for i := 1; i <= 40; i++ {
			g.s.Relate(t, g.ids[i], "accessory_to", g.ids[0])
		}
	}}
)

// inEachSample runs test, in parallel, for each sample, in a database of its own that only it
// analyzes: in the package's one the planner knows what autovacuum last saw of the other tests'
// marketplaces. test makes its marketplaces with newGraph and calls filled once they are.
func inEachSample(t *testing.T, samples []linkSample,
	test func(t *testing.T, newGraph func(n int) *graph, filled func())) {
	t.Helper()
	for _, s := range samples {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			d := testpg.Fresh(t)
			d.Freeze(t)
			newGraph := func(n int) *graph { return newGraphIn(t, d, n) }
			filled := func() { d.Analyze(t) }
			if s.before != nil {
				s.before(t, newGraph(301))
				d.Analyze(t)
				filled = func() {}
			}
			test(t, newGraph, filled)
		})
	}
}

// inBundles is the edges that make g0 a component of each of g1 to g(n).
func inBundles(n int) (es []edge) {
	for i := 1; i <= n; i++ {
		es = append(es, edge{whole: i, part: 0, qty: 1})
	}
	return es
}

// guardWork is the units of work of each guard of a write that adds components to g0.
func (g *graph) guardWork(t *testing.T) map[string]float64 {
	t.Helper()
	db, recorded := g.d.PlatformRecording(t, platform.RoleApp)
	slugs := []string{g.slugs[0]}
	if err := db.Read(context.Background(), g.s.Tenant, func(p *runtime.Pipeline) error {
		pl := catalogdb.WrapPipeline(p)
		tenant := int64(g.s.Tenant)
		pl.BundleContainers(tenant, slugs, catalog.MaxBundleContainers)
		pl.BundleCycle(tenant, slugs, catalog.MaxBundleContainers+1)
		pl.BundleChecks(tenant, slugs, catalog.MaxBundleContainers+1, catalog.MaxBundleDepth,
			catalog.MaxBundleLinks, catalog.MaxBundleWalkLinks, catalog.MaxBundleQuantity)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	explain := g.d.Explainer(t, g.s.Tenant, testpg.PlanLimit)
	work := map[string]float64{}
	for _, q := range recorded.Take() {
		for name, text := range map[string]string{"containers": "AS too_many",
			"cycle": "up(start_id, id)", "checks": "AS verdict"} {
			if strings.Contains(q.SQL, text) {
				work[name] = explain(q).Work
			}
		}
	}
	if len(work) != 3 {
		t.Fatalf("%d of the 3 guards were sent", len(work))
	}
	return work
}

// What the guards cost does not grow with the bundles a bundle is contained in: past
// MaxBundleContainers they refuse, and what they read to find that is the same for any number.
func TestBundleGuardsCostTheSameWhateverTheContainers(t *testing.T) {
	t.Parallel()
	inEachSample(t, []linkSample{ownLinks, oneComponent}, func(t *testing.T,
		newGraph func(int) *graph, filled func()) {
		const few, many = catalog.MaxBundleContainers + 100, 1500
		graphs := map[int]*graph{} // by containers
		for _, containers := range []int{few, many} {
			g := newGraph(containers + 1)
			g.rawEdges(t, inBundles(containers)) // as the owner would (no counters)
			refusedAs(t, fmt.Sprint(containers, " containers"),
				g.put(edge{whole: 0, part: 1, qty: 1}), catalog.TooManyContainers)
			graphs[containers] = g
		}
		filled()
		work := map[int]map[string]float64{} // by containers, then guard
		for containers, g := range graphs {
			work[containers] = g.guardWork(t)
			t.Logf("%d containers: %v", containers, work[containers])
		}
		for guard, w := range work[many] {
			if w > 25_000 {
				t.Errorf("%s: %.0f units of work for %d containers", guard, w, many)
			}
			if w > 1.2*work[few][guard] {
				t.Errorf("%s: %.0f units of work for %d containers, %.0f for %d", guard, w, many,
					work[few][guard], few)
			}
		}
	})
}

// rawEdges stores the edges as the owner would (no counters, no guards): the shapes that legal
// writes reach, built in one statement.
func (g *graph) rawEdges(t *testing.T, es []edge) {
	t.Helper()
	var parts, wholes, qtys []int64
	for _, e := range es {
		parts, wholes = append(parts, g.ids[e.part]), append(wholes, g.ids[e.whole])
		qtys = append(qtys, int64(e.qty))
	}
	g.s.Exec(t, `INSERT INTO catalog.product_relations (tenant_id, from_product_id,
			to_product_id, relation, quantity)
		SELECT $1, f, w, 'part_of_bundle', q
		FROM unnest($2::bigint[], $3::bigint[], $4::bigint[]) AS u(f, w, q)`,
		g.s.Tenant, parts, wholes, qtys)
}

// Legal writes, each within every bound, make x (990 components) part of 20 bundles; then a
// component more for x, or for a component of x, is within every bound too, and accepted: the
// checks read x's components once, not once for each bundle that contains x (21 times 991 links
// would pass MaxBundleWalkLinks, and x could never be added to again: edges are not deleted).
func TestBundlesInManyBundlesCanStillBeAddedTo(t *testing.T) {
	t.Parallel()
	const components, containers = catalog.MaxBundleLinks - 10, 20
	g := newGraph(t, 1+components+containers+2)
	const x = 0
	if err := g.putAll(wide(components)); err != nil {
		t.Fatalf("x's components: %v", err)
	}
	for b := components + 1; b <= components+containers; b++ {
		if err := g.put(edge{whole: b, part: x, qty: 1}); err != nil {
			t.Fatalf("x into bundle %d: %v", b, err)
		}
	}
	fresh := components + containers + 1
	if err := g.put(edge{whole: x, part: fresh, qty: 1}); err != nil {
		t.Errorf("a component more for x (991 links, each container 992 <= %d): %v",
			catalog.MaxBundleLinks, err)
	}
	if err := g.put(edge{whole: 1, part: fresh + 1, qty: 1}); err != nil {
		t.Errorf("a component of x's component g1: %v", err)
	}
}

// The checks of a write walk the bundles it changes level by level, a level that several reach at
// the same depth once: b is part of 21 bundles, each with 951 components of its own (the same 951
// products, through links of each bundle's own, so that their second levels are one: b and the
// 951), so b with 4 components makes 21 * 952 links at the first level of the 21, 4 at b's and 4
// at the level they share: MaxBundleWalkLinks, accepted. A fifth component makes two more, and
// is refused as TooManyLinksToCheck, with the budget as its limit, storing nothing.
func TestTheChecksOfABundleWriteHaveABudget(t *testing.T) {
	t.Parallel()
	const containers, own, before = 21, 951, 3 // 21 * 952 + 2 * 4 = 20,000
	// g0 is b, g1..g21 the containers, then their components, b's, and two to add
	const b, firstOwn = 0, containers + 1
	const firstB = firstOwn + own
	const add = firstB + before
	g := newGraph(t, add+2)
	var es []edge
	for c := 1; c <= containers; c++ {
		es = append(es, edge{whole: c, part: b, qty: 1})
		for i := range own {
			es = append(es, edge{whole: c, part: firstOwn + i, qty: 1})
		}
	}
	for i := range before {
		es = append(es, edge{whole: b, part: firstB + i, qty: 1})
	}
	g.rawEdges(t, es)
	if err := g.put(edge{whole: b, part: add, qty: 1}); err != nil {
		t.Fatalf("at the budget: %v", err)
	}
	err := g.put(edge{whole: b, part: add + 1, qty: 1})
	if got, ok := catalog.AsBoundError(err); !ok || got.Bound != catalog.TooManyLinksToCheck ||
		got.Limit != catalog.MaxBundleWalkLinks || !strings.Contains(got.Error(), "20000") {
		t.Fatalf("two links past the budget: %v", err)
	}
	if _, stored := g.stored(t)[[2]int{b, add + 1}]; stored {
		t.Errorf("the refused edge was stored")
	}
}

// What the checks of a write cost grows with the levels they read, not with the bundles that share
// them: x has nearly MaxBundleLinks components and is part of 49 bundles, each part of 3 more, so
// a component more for x changes 197 bundles that all contain x's expansion. Read one bundle at a
// time, that was 197 walks of it (3.5M units of work, 0.8 s); x's components are read once for
// each depth they are at, three times (79K units, 0.1 s). The write is accepted.
func TestTheChecksOfABundleWriteReadSharedComponentsOnce(t *testing.T) {
	t.Parallel()
	samples := []linkSample{ownLinks, oneLink, oneComponent, accessoriesOnly}
	inEachSample(t, samples, func(t *testing.T, newGraph func(int) *graph, filled func()) {
		const components, bundles, outer = catalog.MaxBundleLinks - 10, 49, 3
		g := newGraph(1 + components + bundles*(1+outer) + 1)
		const x = 0
		es := wide(components)
		next := components + 1
		for range bundles {
			b := next
			es = append(es, edge{whole: b, part: x, qty: 1})
			for i := range outer {
				es = append(es, edge{whole: b + 1 + i, part: b, qty: 1})
			}
			next = b + 1 + outer
		}
		g.rawEdges(t, es)
		filled()
		if err := g.put(edge{whole: x, part: next, qty: 1}); err != nil {
			t.Fatalf("a component more: %v", err)
		}

		db, recorded := g.d.PlatformRecording(t, platform.RoleApp)
		if err := db.Read(context.Background(), g.s.Tenant, func(p *runtime.Pipeline) error {
			catalogdb.WrapPipeline(p).BundleChecks(int64(g.s.Tenant), []string{g.slugs[x]},
				catalog.MaxBundleContainers+1, catalog.MaxBundleDepth, catalog.MaxBundleLinks,
				catalog.MaxBundleWalkLinks, catalog.MaxBundleQuantity)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		explain := g.d.Explainer(t, g.s.Tenant, testpg.PlanLimit)
		for _, q := range recorded.Take() {
			if !strings.Contains(q.SQL, "AS verdict") {
				continue
			}
			if w := explain(q).Work; w > 150_000 {
				t.Errorf("%.0f units of work for the checks of the write", w)
			}
		}
	})
}

// The bound of a component's quantity is on each component: g0 has 999,999,999,000 of g2 (through
// a thousand g1) and 2000 of g3, the largest of its two levels, which together pass
// MaxBundleQuantity although neither component does; g2 one past the bound is refused, and g2
// exactly at it (another 1000 of g2 directly, beside the 2000 of g3) is accepted.
func TestTheQuantityBoundIsOnEachComponent(t *testing.T) {
	t.Parallel()
	const k = (catalog.MaxBundleQuantity - 1) / 1000
	g := newGraph(t, 5)
	if err := g.put(edge{whole: 0, part: 1, qty: 1000}, edge{whole: 1, part: 2, qty: k},
		edge{whole: 0, part: 3, qty: 2000}); err != nil {
		t.Fatalf("each component within the bound: %v", err)
	}
	if c := contents(t, g.app, g.s.Tenant, g.ids[0])[0]; c.OverBounds {
		t.Errorf("the bundle reads as over the bounds")
	}
	refusedAs(t, "g2 past the bound", g.put(edge{whole: 0, part: 2,
		qty: int32(catalog.MaxBundleQuantity - 1000*k + 1)}), catalog.BundleOverBounds)
	if err := g.put(edge{whole: 0, part: 2,
		qty: int32(catalog.MaxBundleQuantity - 1000*k)}); err != nil {
		t.Errorf("g2 exactly at the bound: %v", err)
	}
}

// The quantities a bundle's walk adds up are bounded, level by level, by each level's largest leaf:
// g0 has 2,000,000 of g1 and 1 of g2 directly, and 999,999,000,000 more of g1 through g3, so
// 1,000,001,000,000 of g1, past MaxBundleQuantity. Bounded by its smallest leaf instead, the first
// level would add 1 and the bundle would read as within the bound without the exact check.
func TestALevelIsBoundedByItsLargestLeaf(t *testing.T) {
	t.Parallel()
	g := newGraph(t, 4)
	refusedAs(t, "g1 past the bound", g.put(edge{whole: 0, part: 3, qty: 999_999},
		edge{whole: 3, part: 1, qty: 1_000_000}, edge{whole: 0, part: 2, qty: 1},
		edge{whole: 0, part: 1, qty: 2_000_000}), catalog.BundleOverBounds)
}

// A level is the products a bundle reaches at a depth and their quantities: x is part of t1 once
// and of t2 twice, so t1's and t2's first levels are the same product in other quantities, and
// their walks other chains of levels. x has 600 components, and one more is within every bound
// (t1 and t2 have 602 links each); were the levels one, the walks of t1 and t2 would follow each
// other's chains as well, and count twice the links.
func TestLevelsOfOtherQuantitiesAreOtherLevels(t *testing.T) {
	t.Parallel()
	const components = 600
	const x, t1, t2, more = 0, components + 1, components + 2, components + 3
	g := newGraph(t, more+1)
	g.rawEdges(t, append(wide(components), edge{whole: t1, part: x, qty: 1},
		edge{whole: t2, part: x, qty: 2}))
	if err := g.put(edge{whole: x, part: more, qty: 1}); err != nil {
		t.Errorf("a component more for x: %v", err)
	}
}

// BundleChecks agrees with what BundleComponents, the read, says of each bundle a write changes,
// on random small graphs (cycles, diamonds and shared parts among them) under random small bounds:
// the verdict is 2 (over the bounds) exactly when one of the bundles reads as over them. Each case
// is a graph of its own among 7 products, and both statements run in one transaction.
func TestBundleChecksAgreeWithTheReadOfEachBundle(t *testing.T) {
	t.Parallel()
	const cases, per = 150, 7
	g := newGraph(t, cases*per)
	r := rand.New(rand.NewPCG(4, 33))
	type check struct {
		base            int
		edges           map[[2]int]int32 // whole, part (indexes within the case)
		slugs           []int
		depth           int32
		links, quantity int64
		reachedBy       map[int][]int // part -> wholes
	}
	var all []check
	var raw []edge
	for c := range cases {
		k := check{base: c * per, edges: map[[2]int]int32{}, reachedBy: map[int][]int{}}
		for range r.IntN(12) {
			w, p := r.IntN(per), r.IntN(per)
			if _, ok := k.edges[[2]int{w, p}]; ok || w == p {
				continue
			}
			q := int32(1 + r.IntN(4))
			k.edges[[2]int{w, p}] = q
			k.reachedBy[p] = append(k.reachedBy[p], w)
			raw = append(raw, edge{whole: k.base + w, part: k.base + p, qty: q})
		}
		for range 1 + r.IntN(2) {
			k.slugs = append(k.slugs, r.IntN(per))
		}
		k.depth, k.links, k.quantity = int32(r.IntN(5)), int64(1+r.IntN(9)), int64(1+r.IntN(30))
		all = append(all, k)
	}
	g.rawEdges(t, raw)
	// every statement of every case in one pipeline: one round trip
	pool := g.d.Open(t, platform.RoleApp, true)
	tx, _ := testpg.BeginScoped(t, pool, g.s.Tenant, nil)
	pl := catalogdb.New(pool).WithTx(tx).Pipeline(context.Background())
	tenant := int64(g.s.Tenant)
	verdicts := make([]*runtime.RowFuture[int32], len(all))
	reads := make([]map[int]*runtime.SliceFuture[catalogdb.BundleComponent], len(all))
	for i, k := range all {
		var slugs []string
		for _, s := range k.slugs {
			slugs = append(slugs, g.slugs[k.base+s])
		}
		verdicts[i] = pl.BundleChecks(tenant, slugs, catalog.MaxBundleContainers+1, k.depth,
			k.links, catalog.MaxBundleWalkLinks, k.quantity)
		// the bundles the write changes: the written ones and every bundle that contains one
		changed := map[int]bool{}
		var up func(int)
		up = func(p int) {
			if !changed[p] {
				changed[p] = true
				for _, w := range k.reachedBy[p] {
					up(w)
				}
			}
		}
		for _, s := range k.slugs {
			up(s)
		}
		reads[i] = map[int]*runtime.SliceFuture[catalogdb.BundleComponent]{}
		for b := range changed {
			reads[i][b] = pl.BundleComponents(tenant, runtime.Val(g.ids[k.base+b]), k.links,
				k.depth, k.quantity)
		}
	}
	if err := pl.Flush(); err != nil {
		t.Fatal(err)
	}
	for i, k := range all {
		verdict, err := verdicts[i].Get()
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		var over []int
		for b, read := range reads[i] {
			rows, err := read.Get()
			if err != nil {
				t.Fatalf("case %d: %v", i, err)
			}
			if len(rows) > 0 && rows[0].OverBounds {
				over = append(over, b)
			}
		}
		if want := map[bool]int32{false: 0, true: 2}[len(over) > 0]; verdict != want {
			t.Errorf("case %d: verdict %d, want %d (over the bounds: %v); edges %v, written %v, "+
				"depth %d, links %d, quantity %d", i, verdict, want, over, k.edges, k.slugs,
				k.depth, k.links, k.quantity)
		}
	}
}
