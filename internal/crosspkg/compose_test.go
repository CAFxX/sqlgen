package crosspkg_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/c"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/d"
	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
	_ "modernc.org/sqlite"
)

func openDB(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, name TEXT NOT NULL);
		INSERT INTO items VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 1, 'z');`); err != nil {
		t.Fatal(err)
	}
	return db
}

func ids(items []a.Item) []int64 {
	out := make([]int64, 0, len(items))
	for _, it := range items {
		out = append(out, it.ID)
	}
	return out
}

type comp struct {
	name string
	q    func() runtime.Query
	want []int64 // the rows of a.ListItems(q)
}

// Depth 1: a.Pick, b.Pick and c.Pick have the same statement name, position, parameters and shape, and
// different SQL. Their tags are exact, so the parent's cache key is exact: only the statement identity
// tells the three apart.
var depth1 = []comp{
	{"a.Pick", func() runtime.Query { return a.PickQuery(1) }, []int64{1, 3}},
	{"b.Pick", func() runtime.Query { return b.PickQuery(1) }, []int64{2}},
	{"c.Pick", func() runtime.Query { return c.PickQuery(1) }, []int64{2, 3}},
}

// Depth 2 and 3: queries that compose queries (a.Wrap keeps its input's ids, c.Wrap takes the others).
var nested = []comp{
	{"a.Wrap(a.Pick)", func() runtime.Query { return a.WrapQuery(a.PickQuery(1)) }, []int64{1, 3}},
	{"c.Wrap(a.Pick)", func() runtime.Query { return c.WrapQuery(a.PickQuery(1)) }, []int64{2}},
	{"a.Wrap(b.Pick)", func() runtime.Query { return a.WrapQuery(b.PickQuery(1)) }, []int64{2}},
	{"c.Wrap(b.Pick)", func() runtime.Query { return c.WrapQuery(b.PickQuery(1)) }, []int64{1, 3}},
	{"c.Wrap(c.Wrap(b.Pick))", func() runtime.Query { return c.WrapQuery(c.WrapQuery(b.PickQuery(1))) }, []int64{2}},
	{"a.Wrap(c.Wrap(c.Pick))", func() runtime.Query { return a.WrapQuery(c.WrapQuery(c.PickQuery(1))) }, []int64{1}},
}

func TestQueriesOfDifferentPackagesHaveDifferentTags(t *testing.T) {
	t.Parallel()
	tags := map[uint64]string{}
	for _, cm := range depth1 {
		tag := rt.QueryShapeTag(cm.q())
		if tag>>63 != 0 {
			t.Errorf("%s: tag %#x is not exact", cm.name, tag)
		}
		if other, dup := tags[tag]; dup {
			t.Errorf("%s and %s share the tag %#x", cm.name, other, tag)
		}
		tags[tag] = cm.name
	}
}

// Every composition, in an order that changes every round so each one runs against a cache warmed by the
// others, returns its own rows.
func runCompositions(t *testing.T, set []comp, prepared bool) runtime.CacheStats {
	t.Helper()
	q := a.New(openDB(t)).WithPrepared(prepared)
	ctx := context.Background()
	for r := range 4 {
		for i := range set {
			cm := set[(i+r)%len(set)]
			got, err := q.ListItems(ctx, cm.q())
			if err != nil {
				t.Fatalf("round %d %s: %v", r, cm.name, err)
			}
			if !slices.Equal(ids(got), cm.want) {
				t.Errorf("round %d prepared=%v %s: got %v want %v", r, prepared, cm.name, ids(got), cm.want)
			}
		}
	}
	return q.CacheStats()
}

func TestComposedQueriesOfDifferentPackages(t *testing.T) {
	t.Parallel()
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprint("prepared=", prepared), func(t *testing.T) {
			t.Parallel()
			st := runCompositions(t, depth1, prepared)
			if st.SQLKeyed != 0 {
				t.Errorf("depth-1 compositions are exactly keyed, got SQLKeyed=%d", st.SQLKeyed)
			}
			// A query composing queries is keyed by its SQL in its parent, and that fallback is counted.
			if st := runCompositions(t, nested, prepared); st.SQLKeyed != uint64(4*len(nested)) {
				t.Errorf("nested compositions: SQLKeyed=%d, want %d", st.SQLKeyed, 4*len(nested))
			}
		})
	}
}

func TestComposedQueriesOfDifferentPackagesInOnePipeline(t *testing.T) {
	t.Parallel()
	q := a.New(openDB(t))
	set := append(slices.Clone(depth1), nested...)
	for r := range 3 {
		pl := q.Pipeline(context.Background())
		futs := make([]*runtime.SliceFuture[a.Item], len(set))
		for i := range set {
			futs[i] = pl.ListItems(set[(i+r)%len(set)].q())
		}
		if err := pl.Flush(); err != nil {
			t.Fatal(err)
		}
		for i, f := range futs {
			cm := set[(i+r)%len(set)]
			if got, err := f.Get(); err != nil || !slices.Equal(ids(got), cm.want) {
				t.Errorf("round %d %s: got %v, %v; want %v", r, cm.name, ids(got), err, cm.want)
			}
		}
	}
}

func TestComposedQueriesOfDifferentPackagesConcurrently(t *testing.T) {
	t.Parallel()
	q := a.New(openDB(t))
	var wg sync.WaitGroup
	errs := make(chan string, 8)
	for g := range 8 {
		wg.Go(func() {
			for i := range 24 {
				cm := depth1[(g+i)%len(depth1)]
				if got, err := q.ListItems(context.Background(), cm.q()); err != nil || !slices.Equal(ids(got), cm.want) {
					errs <- fmt.Sprintf("%s: got %v, %v; want %v", cm.name, ids(got), err, cm.want)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

// A query of a package generated for another engine is rejected before anything runs, at any depth.
func TestComposedQueryOfAnotherEngineFails(t *testing.T) {
	t.Parallel()
	q := a.New(openDB(t))
	ctx := context.Background()
	for name, sub := range map[string]runtime.Query{
		"postgres child":         d.PickQuery(1),
		"postgres grandchild":    a.WrapQuery(d.PickQuery(1)),
		"uninitialised children": a.WrapQuery(runtime.Query{}),
	} {
		_, err := q.ListItems(ctx, sub)
		want := runtime.ErrInvalidArgument
		if name == "uninitialised children" {
			want = runtime.ErrUninitializedQuery
		}
		if !errors.Is(err, want) {
			t.Errorf("%s: err = %v, want %v", name, err, want)
		}
		pl := q.Pipeline(ctx)
		pl.ListItems(sub)
		if err := pl.Flush(); !errors.Is(err, want) {
			t.Errorf("%s on a pipeline: err = %v, want %v", name, err, want)
		}
	}
}
