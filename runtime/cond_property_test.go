package runtime_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
)

// The conditions and assertions of the facade's futures are checked against Go predicates over a model of a
// random table, on a generated package over SQLite.

// table is the model of items: the group of each id. Ids and groups are small, so that statements return
// anything from no row to all of them.
type table map[int64]int64

const (
	maxID    = 7
	maxGroup = 3
)

func randomTable(t *testing.T, db *sql.DB, rng *rand.Rand) table {
	t.Helper()
	if _, err := db.Exec("DELETE FROM items"); err != nil {
		t.Fatal(err)
	}
	m := table{}
	for id := int64(1); id <= maxID; id++ {
		if rng.IntN(4) == 0 {
			continue
		}
		m[id] = 1 + rng.Int64N(maxGroup)
		if _, err := db.Exec("INSERT INTO items VALUES (?, ?, 'n')", id, m[id]); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

func (m table) group(g int64) (ids []int64) {
	for id := int64(1); id <= maxID; id++ {
		if got, ok := m[id]; ok && got == g {
			ids = append(ids, id)
		}
	}
	return ids
}

// rowFutureConds are the conditions on a row count that every future has.
type rowFutureConds interface {
	RowsEq(int64) runtime.PipelineCond
	RowsGt(int64) runtime.PipelineCond
	RowsGe(int64) runtime.PipelineCond
	RowsLt(int64) runtime.PipelineCond
	RowsLe(int64) runtime.PipelineCond
	Found() runtime.PipelineCond
	NotFound() runtime.PipelineCond
}

// condition is a PipelineCond and the value the model gives it.
type condition struct {
	name string
	cond runtime.PipelineCond
	want bool
}

func countConditions(name string, f rowFutureConds, rows int64) []condition {
	all := []condition{{name + ".Found", f.Found(), rows > 0}, {name + ".NotFound", f.NotFound(), rows == 0}}
	for n := int64(-1); n <= maxID+1; n++ {
		for _, c := range []condition{
			{"RowsEq", f.RowsEq(n), rows == n},
			{"RowsGt", f.RowsGt(n), rows > n},
			{"RowsGe", f.RowsGe(n), rows >= n},
			{"RowsLt", f.RowsLt(n), rows < n},
			{"RowsLe", f.RowsLe(n), rows <= n},
		} {
			c.name = fmt.Sprintf("%s(%d rows).%s(%d)", name, rows, c.name, n)
			all = append(all, c)
		}
	}
	return all
}

// compose builds a random expression of And, Or and Not over atoms.
func compose(rng *rand.Rand, atoms []condition, depth int) condition {
	if depth == 0 || rng.IntN(4) == 0 {
		return atoms[rng.IntN(len(atoms))]
	}
	a := compose(rng, atoms, depth-1)
	if rng.IntN(3) == 0 {
		return condition{"not " + a.name, a.cond.Not(), !a.want}
	}
	b := compose(rng, atoms, depth-1)
	if rng.IntN(2) == 0 {
		return condition{"(" + a.name + " and " + b.name + ")", a.cond.And(b.cond), a.want && b.want}
	}
	return condition{"(" + a.name + " or " + b.name + ")", a.cond.Or(b.cond), a.want || b.want}
}

// Every condition of every kind of future, the declared column conditions and any And / Or / Not of them
// choose the arm of an If chain that the same predicate over the model chooses.
func TestPropertyFacadeConditionsAreTheirPredicates(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openItems(t)
	q := a.New(db)
	t.Cleanup(func() { _ = q.Close() })
	rng := rand.New(rand.NewPCG(5, 7))
	for round := range 12 {
		m := randomTable(t, db, rng)
		rowID, listGroup, execGroup := 1+rng.Int64N(maxID), 1+rng.Int64N(maxGroup), 1+rng.Int64N(maxGroup)
		var checks []func()
		err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			row := p.GetItem(rowID)
			list := p.ListItems(a.PickQuery(listGroup))
			exec := p.TouchGrp("touched", execGroup)

			found := int64(0)
			if _, ok := m[rowID]; ok {
				found = 1
			}
			ids := m.group(listGroup)
			atoms := slices.Concat(
				countConditions("row", row, found),
				countConditions("list", list, int64(len(ids))),
				countConditions("exec", exec, int64(len(m.group(execGroup)))))
			for _, want := range []int64{rowID, rowID + 1} {
				atoms = append(atoms, condition{fmt.Sprintf("row.IsID(%d)", want), a.GetItemWhere(row).IsID(want), found == 1 && want == rowID})
			}
			for n := int64(0); n <= maxID; n++ {
				atoms = append(atoms, condition{fmt.Sprintf("list%v.IDAbove(%d)", ids, n), a.ListItemsWhere(list).IDAbove(n), len(ids) > 0 && ids[0] > n})
			}

			nothing := func(*a.Pipeline) {}
			conds := slices.Clone(atoms)
			for range 100 {
				conds = append(conds, compose(rng, atoms, 3))
			}
			for _, c := range conds {
				chain := p.If(c.cond, nothing).Else(nothing)
				checks = append(checks, func() {
					if chain.Taken(0) != c.want || chain.Taken(1) == c.want || chain.Skipped() {
						t.Errorf("round %d: %s: arms taken %v / %v, want the condition to be %v", round, c.name, chain.Taken(0), chain.Taken(1), c.want)
					}
				})
			}

			// chains of several arms, and a chain inside the first of them
			for range 40 {
				arms := []condition{compose(rng, atoms, 2), compose(rng, atoms, 2), compose(rng, atoms, 2)}
				nested := compose(rng, atoms, 2)
				var inner *runtime.IfChain[*a.Pipeline]
				chain := p.If(arms[0].cond, func(p *a.Pipeline) { inner = p.If(nested.cond, nothing) }).
					ElseIf(arms[1].cond, nothing).ElseIf(arms[2].cond, nothing)
				withElse := rng.IntN(2) == 0
				if withElse {
					chain.Else(nothing)
				}
				checks = append(checks, func() {
					want := slices.IndexFunc(arms, func(c condition) bool { return c.want })
					if want < 0 && withElse {
						want = len(arms)
					}
					n := len(arms)
					if withElse {
						n++
					}
					for i := range n {
						if chain.Taken(i) != (i == want) {
							t.Errorf("round %d: chain %q, %q, %q: Taken(%d) = %v, want arm %d", round, arms[0].name, arms[1].name, arms[2].name, i, chain.Taken(i), want)
						}
					}
					ran := want == 0
					if inner.Skipped() == ran || inner.Taken(0) != (ran && nested.want) {
						t.Errorf("round %d: nested %s in arm taken %v: Skipped = %v, Taken = %v", round, nested.name, ran, inner.Skipped(), inner.Taken(0))
					}
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		for _, check := range checks {
			check()
		}
		if t.Failed() {
			return
		}
	}
}

// AssertRows(n) fails the pipeline exactly when the operation's row count is not n, AssertFound when it is not
// 1; the error carries the label. A pipeline that passes hands out what the model holds.
func TestPropertyFacadeAssertionsAndResults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openItems(t)
	q := a.New(db)
	t.Cleanup(func() { _ = q.Close() })
	rng := rand.New(rand.NewPCG(17, 19))
	const label = "the one under test"
	for round := range 150 {
		m := randomTable(t, db, rng)
		id, group := 1+rng.Int64N(maxID), 1+rng.Int64N(maxGroup)
		kind := rng.IntN(3)
		var rows int64
		switch kind {
		case 0:
			if _, ok := m[id]; ok {
				rows = 1
			}
		default:
			rows = int64(len(m.group(group)))
		}
		// half the time the count the operation has, so that both outcomes are common
		want := rows
		if rng.IntN(2) == 0 {
			want = rng.Int64N(3)
		}
		found := rng.IntN(3) == 0
		if found {
			want = 1
		}
		var (
			row  *runtime.RowFuture[a.Item]
			list *runtime.SliceFuture[a.Item]
			exec *runtime.ExecFuture
		)
		err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			switch kind {
			case 0:
				if row = p.GetItem(id).Label(label); found {
					row.AssertFound()
				} else {
					row.AssertRows(want)
				}
			case 1:
				if list = p.ListItems(a.PickQuery(group)).Label(label); found {
					list.AssertFound()
				} else {
					list.AssertRows(want)
				}
			default:
				if exec = p.TouchGrp("touched", group).Label(label); found {
					exec.AssertFound()
				} else {
					exec.AssertRows(want)
				}
			}
			return nil
		})
		what := fmt.Sprintf("round %d: kind %d with %d rows asserting %d (AssertFound: %v)", round, kind, rows, want, found)
		if rows != want {
			var failed *runtime.AssertionError
			if !errors.As(err, &failed) || failed.Label != label || failed.Want != want || failed.Op != 0 || !failed.GotKnown || failed.Got != rows {
				t.Fatalf("%s: err = %v", what, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		switch kind {
		case 0:
			got, err := row.Get()
			if rows == 1 && (err != nil || got.ID != id) || rows == 0 && !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("%s: Get = %+v, %v", what, got, err)
			}
		case 1:
			got, err := list.Get()
			var ids []int64
			for _, item := range got {
				ids = append(ids, item.ID)
			}
			if err != nil || !slices.Equal(ids, m.group(group)) {
				t.Fatalf("%s: Get = %v, %v; want ids %v", what, ids, err, m.group(group))
			}
		default:
			res, err := exec.Result()
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			byResult, errResult := res.RowsAffected()
			byFuture, errFuture := exec.RowsAffected()
			if errResult != nil || errFuture != nil || byResult != rows || byFuture != rows {
				t.Fatalf("%s: affected %d (%v), %d (%v)", what, byResult, errResult, byFuture, errFuture)
			}
		}
	}
}
