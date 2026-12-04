package sqlgen_test

import (
	"context"
	"errors"
	"iter"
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

// The zero value of T is a value, and runtime.Null (or a nil pointer) is SQL NULL.
func TestArgValuesAndNull(t *testing.T) {
	ctx := context.Background()
	db, q := setupE2EDB(t)
	var sum *runtime.RowFuture[int64]
	if err := q.PipelineTx(ctx, nil, func(p *Pipeline) error {
		p.FwdInsertLine(runtime.Val(int64(0)), "zero", 4).AssertRows(1)
		p.FwdInsertNullableLine(runtime.Val(new(int64)), "zero by pointer", 1).AssertRows(1)
		p.FwdInsertNullableLine(runtime.Null[int64](), "null", 1).AssertRows(1)
		p.FwdInsertNullableLine(runtime.Val[*int64](nil), "nil", 1).AssertRows(1)
		p.FwdUpsertOrders(nil, runtime.Val(int64(0))).AssertRows(0)
		sum = p.FwdSumQty(ForOrderArg(runtime.Val(int64(0))))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := sum.Get(); err != nil || got != 5 {
		t.Errorf("sum of the lines of order 0 = %d, %v, want 5", got, err)
	}
	var nulls int
	if err := db.QueryRow("SELECT COUNT(*) FROM fwd_lines WHERE order_id IS NULL").Scan(&nulls); err != nil || nulls != 2 {
		t.Errorf("%d NULL lines, %v, want 2", nulls, err)
	}
}

func TestForwardedArgErrorsNameTheParameter(t *testing.T) {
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
			var also []error
			if tc.is != nil {
				also = []error{tc.is}
			}
			wantArgError(t, tc.run(), tc.want, also...)
		})
	}
}
