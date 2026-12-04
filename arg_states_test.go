package sqlgen_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// The one family of argument errors: every message is "sqlgen: invalid argument: <pkg>.<Stmt>: <field or
// option>: <problem>", and every one matches runtime.ErrInvalidArgument.

const (
	argUnset      = "not set (the zero runtime.Arg); write runtime.Val or runtime.Null"
	argEmptySlice = "slice parameter cannot be empty"
	argZeroQuery  = "curried Query argument is uninitialized"
)

func wantArgError(t *testing.T, err error, want string, also ...error) {
	t.Helper()
	if err == nil || err.Error() != "sqlgen: invalid argument: sqlgen_test."+want {
		t.Errorf("err = %v\nwant sqlgen: invalid argument: sqlgen_test.%s", err, want)
	}
	for _, target := range append(also, runtime.ErrInvalidArgument) {
		if !errors.Is(err, target) {
			t.Errorf("errors.Is(%v, %v) = false", err, target)
		}
	}
}

// An unset Arg (the zero value) is refused when the operation is queued: nothing of the pipeline is sent.
func TestUnsetArgIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, q := setupE2EDB(t)
	orders := func() (n int) {
		t.Helper()
		if err := db.QueryRow("SELECT COUNT(*) FROM fwd_orders").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	var unset runtime.Arg[int64]
	for _, tc := range []struct {
		name, want string
		queue      func(p *Pipeline)
	}{
		{"positional", "FwdInsertLine: OrderID", func(p *Pipeline) { p.FwdInsertLine(unset, "x", 1) }},
		{"second of two", "FwdLineSkus: MinQty", func(p *Pipeline) { p.FwdLineSkus(runtime.Val(int64(1)), unset) }},
		{"struct field left out", "FwdInsertLineStruct: SKU", func(p *Pipeline) {
			p.FwdInsertLineStruct(FwdInsertLineStructPipelineParams{OrderID: runtime.Val(int64(1)), Qty: 1})
		}},
		{"empty struct, the first field", "FwdCountLines: OrderID", func(p *Pipeline) { p.FwdCountLines(FwdCountLinesPipelineParams{}) }},
		{"block option", "FwdSumQty: ForID", func(p *Pipeline) { p.FwdSumQty(ForOrderArg(unset)) }},
		{"block option of a struct statement", "FwdLinesOfOrder: AtLeastQty", func(p *Pipeline) {
			p.FwdLinesOfOrder(FwdLinesOfOrderPipelineParams{OrderID: runtime.Val(int64(1))}, AtLeastArg(unset))
		}},
		{"nullable", "FwdInsertNullableLine: OrderID", func(p *Pipeline) { p.FwdInsertNullableLine(runtime.Arg[*int64]{}, "x", 1) }},
		{"Arg of a nil row future", "FwdInsertLine: OrderID", func(p *Pipeline) {
			var f *runtime.RowFuture[int64]
			p.FwdInsertLine(f.Arg(), "x", 1)
		}},
		{"LastInsertIDArg of a nil exec future", "FwdInsertLine: OrderID", func(p *Pipeline) {
			var f *runtime.ExecFuture
			p.FwdInsertLine(f.LastInsertIDArg(), "x", 1)
		}},
		{"in an arm that is not taken, under a condition", "FwdInsertLine: OrderID", func(p *Pipeline) {
			p.If(p.FwdOrderByCustomer("nobody").Found(), func(p *Pipeline) { p.FwdInsertLine(unset, "x", 1) })
		}},
		{"a condition over the refused operation", "FwdCountLines: OrderID", func(p *Pipeline) {
			n := p.FwdCountLines(FwdCountLinesPipelineParams{})
			p.If(n.Found(), func(p *Pipeline) { p.FwdInsertLine(n.Arg(), "x", 1) })
		}},
		{"empty VALUES list, nothing to insert", "FwdUpsertOrders: NewTotal", func(p *Pipeline) { p.FwdUpsertOrders(nil, unset) }},
		{"empty VALUES list with rows returned", "FwdUpsertOrderIDs: NewTotal", func(p *Pipeline) { p.FwdUpsertOrderIDs(nil, unset) }},
		{"empty VALUES list, an argument of an active block", "FwdUpsertOrders: Floor", func(p *Pipeline) { p.FwdUpsertOrders(nil, runtime.Val(int64(1)), KeepAboveArg(unset)) }},
		{"VALUES list", "FwdUpsertOrders: NewTotal", func(p *Pipeline) { p.FwdUpsertOrders([]FwdOrderRow{{"v", 1}}, unset) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := orders()
			// No transaction: had anything been sent, the operation queued first would stay committed.
			p := q.Pipeline(ctx)
			p.FwdInsertOrder("queued before", 1)
			tc.queue(p)
			wantArgError(t, p.Flush(), tc.want+": "+argUnset)
			wantArgError(t, q.PipelineTx(ctx, nil, func(p *Pipeline) error { tc.queue(p); return nil }), tc.want+": "+argUnset)
			if after := orders(); after != before {
				t.Errorf("%d orders, want %d: something was sent", after, before)
			}
		})
	}
}

// argProgram is a random pipeline over the statements with Arg parameters, nested in If arms, together with
// what it must do: fail with the first argument refused in queue order, or else write exactly its lines.
type argProgram struct {
	r         *rand.Rand
	stale     runtime.Arg[int64] // forwarded from another pipeline
	ops, arms int
	arm       []int // the If arms around the code being queued
	taken     bool  // whether those arms are all taken
	producers []argProducer

	refused string // the message of the first refused argument
	kind    string // unset, stale or outside
	orders  int
	lines   []argLine
}

type argProducer struct {
	fut *runtime.RowFuture[int64]
	arm []int
	op  int
}

type argLine struct {
	n     int64                     // the line's qty, unique within the program
	order *int64                    // a value, or nil for NULL
	from  *runtime.RowFuture[int64] // or the producer of a forwarded value
}

func (g *argProgram) refuse(stmt, field, kind, problem string) {
	if g.refused == "" {
		g.refused, g.kind = stmt+": "+field+": "+problem, kind
	}
}

func (g *argProgram) unset(stmt, field string) bool {
	if g.r.IntN(40) != 0 {
		return false
	}
	g.refuse(stmt, field, "unset", argUnset)
	return true
}

// int64Arg is a random state of a parameter declared Arg[int64] of the operation about to be queued.
func (g *argProgram) int64Arg(stmt, field string) (runtime.Arg[int64], argLine) {
	switch {
	case g.unset(stmt, field):
		return runtime.Arg[int64]{}, argLine{}
	case g.r.IntN(60) == 0:
		g.refuse(stmt, field, "stale", fmt.Sprintf("forwards a value from another pipeline (a future of an earlier Pipeline, "+
			"Flush or PipelineTx attempt); forward values within one pipeline only (operation %d)", g.ops))
		return g.stale, argLine{}
	case len(g.producers) > 0 && g.r.IntN(2) == 0:
		// Mostly a producer in scope, sometimes any.
		anywhere := g.r.IntN(3) == 0
		for _, k := range g.r.Perm(len(g.producers)) {
			from := g.producers[k]
			inScope := len(from.arm) <= len(g.arm) && slices.Equal(from.arm, g.arm[:len(from.arm)])
			if !inScope && !anywhere {
				continue
			}
			if !inScope {
				g.refuse(stmt, field, "outside", fmt.Sprintf("forwards the value of sqlgen_test.FwdInsertOrder (operation %d) outside "+
					"the If branch that operation was queued in; queue the consumer in the same branch as its producer or in one "+
					"nested in it (operation %d)", from.op, g.ops))
			}
			return from.fut.Arg(), argLine{from: from.fut}
		}
	}
	v := -g.r.Int64N(3) // never an order id, and often the zero value
	return runtime.Val(v), argLine{order: &v}
}

func (g *argProgram) nullableArg(stmt, field string) (runtime.Arg[*int64], argLine) {
	if g.unset(stmt, field) {
		return runtime.Arg[*int64]{}, argLine{}
	}
	switch g.r.IntN(3) {
	case 0:
		return runtime.Null[int64](), argLine{}
	case 1:
		return runtime.Val[*int64](nil), argLine{}
	}
	v := -g.r.Int64N(3)
	return runtime.Val(&v), argLine{order: &v}
}

func (g *argProgram) line(l argLine) {
	l.n = int64(g.ops)
	if g.taken {
		g.lines = append(g.lines, l)
	}
}

func (g *argProgram) queue(p *Pipeline, depth int) {
	for range 1 + g.r.IntN(4) {
		n := int64(g.ops)
		switch g.r.IntN(6) {
		case 0:
			f := p.FwdInsertOrder("c", 1)
			g.producers = append(g.producers, argProducer{f, slices.Clone(g.arm), g.ops})
			if g.taken {
				g.orders++
			}
		case 1:
			a, l := g.int64Arg("FwdInsertLine", "OrderID")
			p.FwdInsertLine(a, "plain", n)
			g.line(l)
		case 2:
			a, l := g.int64Arg("FwdInsertLineStruct", "OrderID")
			sku := runtime.Val("struct")
			if g.unset("FwdInsertLineStruct", "SKU") {
				sku = runtime.Arg[string]{}
			}
			p.FwdInsertLineStruct(FwdInsertLineStructPipelineParams{OrderID: a, SKU: sku, Qty: n})
			g.line(l)
		case 3:
			a, l := g.nullableArg("FwdInsertNullableLine", "OrderID")
			p.FwdInsertNullableLine(a, "nullable", n)
			g.line(l)
		case 4: // an empty VALUES list writes nothing, and still checks the arguments of the active blocks
			total, _ := g.int64Arg("FwdUpsertOrders", "NewTotal")
			var opts []FwdUpsertOrdersPipelineOption
			if g.r.IntN(2) == 0 {
				floor, _ := g.int64Arg("FwdUpsertOrders", "Floor")
				opts = append(opts, KeepAboveArg(floor))
			}
			p.FwdUpsertOrders(nil, total, opts...)
		case 5:
			if depth == 2 {
				continue
			}
			none := p.FwdOrderByCustomer("nobody")
			g.ops++
			first, cond := g.r.IntN(2) == 0, none.Found()
			if first {
				cond = none.NotFound()
			}
			id, outer, taken := g.arms, g.arm, g.taken
			g.arms += 2
			arm := func(id int, runs bool) func(*Pipeline) {
				return func(p *Pipeline) {
					g.arm, g.taken = append(slices.Clone(outer), id), taken && runs
					g.queue(p, depth+1)
					g.arm, g.taken = outer, taken
				}
			}
			p.If(cond, arm(id, first)).Else(arm(id+1, !first))
			continue
		}
		g.ops++
	}
}

// Whatever mix of unset, NULL, plain and forwarded arguments a pipeline holds, in whatever If arms, taken or
// not: either the first argument refused in queue order fails it and nothing is sent, or the rows written hold
// exactly the arguments, the zero value being a value and runtime.Null or a nil pointer SQL NULL.
func TestArgStatesProperty(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, q := setupE2EDB(t)
	stale := q.Pipeline(ctx).FwdInsertOrder("stale", 1).Arg()
	seen := map[string]int{}
	for seed := range uint64(500) {
		g := &argProgram{r: rand.New(rand.NewPCG(seed, 17)), stale: stale, taken: true}
		p := q.Pipeline(ctx) // no transaction: anything sent would stay
		g.queue(p, 0)
		err := p.Flush()
		var want []string
		if g.refused != "" {
			wantArgError(t, err, g.refused)
			g.orders = 0
			seen[g.kind]++
		} else {
			if err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			seen["ok"]++
			for _, l := range g.lines {
				order := "NULL"
				switch {
				case l.from != nil:
					id, err := l.from.Get()
					if err != nil {
						t.Fatalf("seed %d: %v", seed, err)
					}
					order = fmt.Sprint(id)
					seen["forwarded line"]++
				case l.order != nil:
					order = fmt.Sprint(*l.order)
				default:
					seen["NULL line"]++
				}
				want = append(want, fmt.Sprintf("%d:%s", l.n, order))
			}
		}
		var orders int
		var lines sql.NullString
		if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM fwd_orders),
			(SELECT group_concat(qty || ':' || COALESCE(order_id, 'NULL'), ' ' ORDER BY qty) FROM fwd_lines)`).Scan(&orders, &lines); err != nil {
			t.Fatal(err)
		}
		if orders != g.orders || lines.String != strings.Join(want, " ") {
			t.Errorf("%d orders, lines %q; want %d orders, lines %q", orders, lines.String, g.orders, strings.Join(want, " "))
		}
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
		if _, err := db.Exec("DELETE FROM fwd_lines; DELETE FROM fwd_orders"); err != nil {
			t.Fatal(err)
		}
	}
	// The programs reach every outcome.
	for _, outcome := range []string{"ok", "unset", "stale", "outside", "forwarded line", "NULL line"} {
		if seen[outcome] < 10 {
			t.Errorf("only %d of %q: %v", seen[outcome], outcome, seen)
		}
	}
	t.Log(seen)
}

func TestForwardedArgErrorsNameTheParameter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, q := setupE2EDB(t)
	stale := q.Pipeline(ctx).FwdInsertOrder("dave", 1).Arg()
	p := q.Pipeline(ctx)
	p.FwdOrderByCustomer("x")
	p.FwdInsertLine(stale, "other", 1)
	wantArgError(t, p.Flush(), "FwdInsertLine: OrderID: forwards a value from another pipeline (a future of an earlier Pipeline, Flush or PipelineTx attempt); forward values within one pipeline only (operation 1)")

	p = q.Pipeline(ctx)
	var inner runtime.Arg[int64]
	p.If(p.FwdOrderByCustomer("x").Found(), func(p *Pipeline) { inner = p.FwdInsertOrder("carol", 1).Arg() })
	p.FwdInsertLine(inner, "outside", 1)
	wantArgError(t, p.Flush(), "FwdInsertLine: OrderID: forwards the value of sqlgen_test.FwdInsertOrder (operation 1) outside the If branch that operation was queued in; queue the consumer in the same branch as its producer or in one nested in it (operation 2)")
}

func firstErr[T any](seq iter.Seq2[T, error]) error {
	for _, err := range seq {
		return err
	}
	return nil
}

func emptySeq[T any]() iter.Seq2[T, error] { return func(func(T, error) bool) {} }

// An empty collection, a zero Query and a bad option name the statement and the argument, on every method.
func TestArgumentErrorsNameStatementAndParameter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, q := setupE2EDB(t)
	flush := func(queue func(p *Pipeline)) error {
		p := q.Pipeline(ctx)
		queue(p)
		return p.Flush()
	}
	sub := SubUserIDsByScoreQuery(0)
	cte := ListUsersByIDsQuery([]int64{1})
	badOrder := PageUsersOrderOf(PageUsersOrderByRole.Asc(), PageUsersOrderByRole.Desc())
	cursor := PageUsersSeekAfter(PageUsersRow{}, PageUsersOrderOf(PageUsersOrderByRole.Asc()))
	for _, tc := range []struct {
		name, want string
		is         error
		run        func() error
	}{
		{"IN list", "ListUsersByIDs: IDs: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { _, err := q.ListUsersByIDs(ctx, nil); return err }},
		{"IN list, iterator", "ListUsersByIDs: IDs: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { return firstErr(q.ListUsersByIDsSeq(ctx, nil)) }},
		{"IN list, pipeline", "ListUsersByIDs: IDs: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { return flush(func(p *Pipeline) { p.ListUsersByIDs(nil) }) }},
		{"chunked exec", "BumpUsersByIDs: IDs: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { _, err := q.BumpUsersByIDs(ctx, 1, nil); return err }},
		{"chunked exec, stream", "DeleteQuadsByKeys: Keys: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error {
			_, err := q.DeleteQuadsByKeysStream(ctx, emptySeq[QuadDelKey]())
			return err
		}},
		{"chunked many", "QuadIDsByKeys: Keys: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { _, err := q.QuadIDsByKeys(ctx, QuadIDsByKeysParams{}); return err }},
		{"chunked many, iterator", "QuadIDsByKeys: Keys: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { return firstErr(q.QuadIDsByKeysSeq(ctx, QuadIDsByKeysParams{})) }},
		{"chunked many, stream", "QuadIDsByKeys: Keys: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error {
			_, err := q.QuadIDsByKeysStream(ctx, QuadIDsByKeysParams{}, emptySeq[QuadKey]())
			return err
		}},
		{"never chunked", "UserRoleCountsIn: IDs: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { _, err := q.UserRoleCountsIn(ctx, nil); return err }},
		{"in a composed query", "ListUsersByIDs: IDs: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error {
			_, err := q.UsersFromCTEAndInSubquery(ctx, ListUsersByIDsQuery(nil), sub)
			return err
		}},
		{"in a block", "SearchUsersCoupled: Roles: " + argEmptySlice, runtime.ErrEmptySliceParam, func() error { _, err := q.SearchUsersCoupled(ctx, WithRoles(nil)); return err }},
		{"zero Query", "UsersFromCTEAndInSubquery: Ctesub: " + argZeroQuery, runtime.ErrUninitializedQuery, func() error {
			_, err := q.UsersFromCTEAndInSubquery(ctx, runtime.Query{}, sub)
			return err
		}},
		{"zero Query, pipeline", "UsersFromCTEAndInSubquery: Idsub: " + argZeroQuery, runtime.ErrUninitializedQuery, func() error {
			return flush(func(p *Pipeline) { p.UsersFromCTEAndInSubquery(cte, runtime.Query{}) })
		}},
		{"option twice", "SearchUsersCoupled: WithRoles: option passed twice", nil, func() error {
			_, err := q.SearchUsersCoupled(ctx, WithRoles([]string{"a"}), WithRoles([]string{"b"}))
			return err
		}},
		{"nil option", "SearchUsersCoupled: opts: nil option, or a value no option constructor of this package made", nil, func() error {
			return flush(func(p *Pipeline) { p.SearchUsersCoupled(nil) })
		}},
		{"a bad option of a composed query", "SearchUsersCoupled: opts: nil option, or a value no option constructor of this package made", nil, func() error {
			_, err := q.UsersFromCTEAndInSubquery(ctx, SearchUsersCoupledQuery(nil), sub)
			return err
		}},
		{"column mask", "ListUsersByIDs: SelectCols: column mask 0x10000000000 has bits the statement does not have (all columns: 0x3f)", nil, func() error {
			_, err := q.ListUsersByIDs(ctx, []int64{1}, 1<<40)
			return err
		}},
		{"order", "PageUsers: Order: the order repeats a column, has a zero term or names a column the statement does not have (sort columns: role, score, id)", nil, func() error {
			_, err := q.PageUsers(ctx, PageUsersParams{Order: badOrder, Limit: 1})
			return err
		}},
		{"order, with a cursor", "PageUsers: Order: the order repeats a column, has a zero term or names a column the statement does not have (sort columns: role, score, id)", nil, func() error {
			_, err := q.PageUsers(ctx, PageUsersParams{Order: badOrder, Seek: cursor, Limit: 1})
			return err
		}},
		{"cursor of another order", "PageUsers: Seek: the cursor was built under the order (role ASC, id ASC) and cannot be used with the order (score ASC, id ASC)", nil, func() error {
			_, err := q.PageUsers(ctx, PageUsersParams{Order: PageUsersOrderOf(PageUsersOrderByScore.Asc()), Seek: cursor, Limit: 1})
			return err
		}},
		{"collection field of a Stream", "QuadIDsByKeys: Keys: must be empty: Stream takes the rows from seq", nil, func() error {
			_, err := q.QuadIDsByKeysStream(ctx, QuadIDsByKeysParams{Keys: []QuadKey{{"a", 1}}}, emptySeq[QuadKey]())
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var also []error
			if tc.is != nil {
				also = []error{tc.is}
			}
			wantArgError(t, tc.run(), tc.want, also...)
		})
	}
}
