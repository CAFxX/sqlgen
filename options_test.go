package sqlgen_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

const optionStmts = `  - name: A
    kind: many
    sql: |
      SELECT id:int64 FROM t WHERE org = :org:int64 {?Shared: AND x = :x:int64} {?OnlyA: AND y = org}
      {?Late: AND k = :k:int64} AND k2 = :k
  - name: B
    kind: many
    sql: |
      SELECT id:int64 FROM u WHERE 1=1 {?Shared: AND u.x = :x:int64} {?Fwd: AND f = :f:Arg[int64] AND g = :g:string}
      {?InOrg: AND org = :org:int64} {?Twice: AND z = :z:int64} {?Twice: AND w = :z}
  - name: C
    kind: one
    args: struct
    sql: |
      SELECT id:int64, n:int64 FROM t WHERE n = :n:int64 {?Fwd: AND f = :f:Arg[int64] AND g = :g:string} {?Same: AND m = :n}
  - name: D
    kind: many
    sql: |
      SELECT id:int64 FROM t WHERE a = :opts:int64 AND b = :opts_param:int64 {?Pair: AND c = :args:int64 AND d = :args_param:int64}
`

func TestOptionAPIShape(t *testing.T) {
	t.Parallel()
	src, err := genYAML("postgres", optionStmts)
	if err != nil {
		t.Fatal(err)
	}
	code := strings.Join(strings.Fields(string(src)), " ")
	for _, want := range []string{
		"func (q *Queries) A(ctx context.Context, org int64, kParam int64, opts ...AOption) ([]int64, error)",
		// A parameter first declared in a block and used again outside is required too.
		"func Late() AOption",
		"func (q *Queries) B(ctx context.Context, opts ...BOption) ([]int64, error)",
		"func (q *Queries) C(ctx context.Context, args CParams, opts ...COption)",
		"func Shared(x int64) interface { AOption BOption }",
		"func OnlyA() AOption",
		"func Fwd(f int64, g string) interface { BOption COption }",
		"func FwdArg(f runtime.Arg[int64], g string) interface { BPipelineOption CPipelineOption }",
		"func (pl *Pipeline) B(opts ...BPipelineOption)",
		"func (pl *Pipeline) A(org int64, kParam int64, opts ...AOption)",
		// A parameter used outside the blocks is required; the block that repeats it carries nothing.
		"func Same() COption",
		// A block written twice is one option.
		"func Twice(z int64) BOption",
		"type CParams struct { N int64 SelectCols CCols }",
		// Parameters whose Go names would meet in a suffix stay two.
		"func (q *Queries) D(ctx context.Context, optsParam int64, optsParamParam int64, opts ...DOption)",
		"func Pair(argsParam int64, argsParamParam int64) DOption",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("missing %q", want)
		}
	}
	if t.Failed() {
		t.Fatalf("generated:\n%s", src)
	}

	// Options are typed per statement, and a constructor with a plain value is the only one a Queries method takes.
	for _, tc := range []struct{ call, want string }{
		{"q.A(ctx, 1, 2, Shared(1), OnlyA(), Late())", ""},
		{"q.B(ctx, Shared(1), Fwd(1, \"\"), InOrg(2))", ""},
		{"q.Pipeline(ctx).B(Fwd(1, \"\"), Shared(1))", ""},
		{"q.Pipeline(ctx).B(FwdArg(runtime.Val(int64(1)), \"\"))", ""},
		{"q.B(ctx, OnlyA())", "OnlyA"},
		{"q.A(ctx, 1, 2, Fwd(1, \"\"))", "Fwd"},
		{"q.B(ctx, FwdArg(runtime.Val(int64(1)), \"\"))", "FwdArg"},
	} {
		use := "\nfunc use(ctx context.Context, q *Queries) { " + tc.call + " }\n"
		errs, err := typeCheckErrors("options_use", append(slices.Clone(src), use...))
		if err != nil {
			t.Fatal(err)
		}
		if tc.want == "" && len(errs) > 0 {
			t.Errorf("%s: %v", tc.call, errs[0])
		}
		if tc.want != "" && (len(errs) != 1 || !strings.Contains(errs[0].Error(), tc.want)) {
			t.Errorf("%s: want a type error about %s, got %v", tc.call, tc.want, errs)
		}
	}
}

func TestOptionGenerationErrors(t *testing.T) {
	t.Parallel()
	stmt := func(name, extra, where string) string {
		return "  - name: " + name + "\n    kind: many\n" + extra + "    sql: |\n      SELECT id:int64 FROM t WHERE 1=1 " + where + "\n"
	}
	for _, tc := range []struct {
		name, stmts string
		want        []string
	}{
		{"shared name, other type", stmt("A", "", "{?By: AND x = :x:int64}") + stmt("B", "", "{?By: AND x = :x:string}"), []string{"By", "statement A", "statement B"}},
		{"shared name, other parameter name", stmt("A", "", "{?By: AND x = :x:int64}") + stmt("B", "", "{?By: AND x = :y:int64}"), []string{"By", "statement A", "statement B"}},
		{"shared name, forwardable in one", stmt("A", "", "{?By: AND x = :x:int64}") + stmt("B", "", "{?By: AND x = :x:Arg[int64]}"), []string{"By", "statement A", "statement B"}},
		{"shared name, other arity", stmt("A", "", "{?By: AND x = 1}") + stmt("B", "", "{?By: AND x = :x:int64}"), []string{"By", "statement A", "statement B"}},
		{"parameter of two blocks", stmt("A", "", "{?P: AND x = :x:int64} {?R: AND y = :x}"), []string{"statement A", `"x"`, "{?P", "{?R"}},
		{"constructor and result type", stmt("A", "    result_type: Row\n", "{?Row: AND x = 1}") + "", []string{"Row", "statement A"}},
		{"constructor and tuple struct", "  - name: A\n    kind: many\n    sql: |\n      SELECT id:int64 FROM t WHERE (a) IN (:k:[]Key(V:int64)) {?Key: AND x = 1}\n", []string{"Key", "statement A"}},
		{"constructor and option type", stmt("A", "", "{?BOption: AND x = 1}") + stmt("B", "", "{?Y: AND x = 1}"), []string{"BOption"}},
		{"constructor and forwarding constructor", stmt("A", "", "{?By: AND x = :x:Arg[int64]}") + stmt("B", "", "{?ByArg: AND x = 1}"), []string{"ByArg", "statement A", "statement B"}},
		{"constructor and a query builder", stmt("A", "", "{?BQuery: AND x = 1}") + stmt("B", "", ""), []string{"BQuery", "statement A"}},
		{"option type of two statements", stmt("A", "", "{?X: AND x = :x:Arg[int64]}") + stmt("APipeline", "", "{?Y: AND x = 1}"), []string{"APipelineOption", "statements A and APipeline"}},
		{"parameter named as the embedded params", stmt("S", "    args: struct\n", "AND a = :a:int64 {?X: AND x = :s_params:int64}"), []string{`"s_params"`, "SParams"}},
		{"block without a name", stmt("A", "", "{? AND x = 1}"), []string{"statement A", "expected the block name"}},
		{"block without a colon", stmt("A", "", "{?By AND x = 1}"), []string{"statement A", `expected ':' after the optional block name "By"`}},
		{"too many blocks", stmt("A", "", manyBlocks(65)), []string{"statement A", "maximum of 64 optional blocks"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := genYAML("postgres", tc.stmts)
			if err == nil {
				t.Fatal("generated")
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
		})
	}
}

func manyBlocks(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "{?B%d: AND x = 1} ", i)
	}
	return b.String()
}

// The shapes that combine blocks with the argument styles, a projection, forwarding, chunking and VALUES.
func TestOptionShapes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, q := setupE2EDB(t)
	alice, err := q.FwdInsertOrder(ctx, "alice", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, qty := range []int64{1, 5} {
		if _, err := q.FwdInsertLine(ctx, alice, "sku", qty); err != nil {
			t.Fatal(err)
		}
	}

	// Positional with a projection: the mask is an option, also next to a forwarded value.
	// Struct style with a projection: the mask stays a field, also of the pipeline params.
	var above *runtime.SliceFuture[FwdOrdersAboveRow]
	var lines *runtime.SliceFuture[FwdLinesOfOrderRow]
	err = q.PipelineTx(ctx, nil, func(p *Pipeline) error {
		o := p.FwdInsertOrder("bob", 20)
		above = p.FwdOrdersAbove(0, FromOrderArg(o.Arg()), FwdOrdersAboveColID)
		lines = p.FwdLinesOfOrder(FwdLinesOfOrderPipelineParams{OrderID: runtime.Val(alice), SelectCols: FwdLinesOfOrderColQty},
			AtLeastArg(runtime.Val(int64(2))))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := above.Get(); err != nil || len(got) != 1 || got[0] != (FwdOrdersAboveRow{ID: alice + 1}) {
		t.Errorf("above = %+v, %v", got, err)
	}
	if got, err := lines.Get(); err != nil || len(got) != 1 || got[0] != (FwdLinesOfOrderRow{Qty: 5}) {
		t.Errorf("lines = %+v, %v", got, err)
	}
	got, err := q.FwdLinesOfOrder(ctx, FwdLinesOfOrderParams{OrderID: alice}, AtLeast(0))
	if err != nil || len(got) != 2 {
		t.Errorf("sequential lines = %+v, %v", got, err)
	}

	// Struct style, chunked: the options apply to a slice argument and to a stream of it.
	args := FwdOrdersByIDParams{Min: 0, IDs: []int64{alice, alice + 1}}
	if ids, err := q.FwdOrdersByID(ctx, args, OfCustomer("alice")); err != nil || !slices.Equal(ids, []int64{alice}) {
		t.Errorf("by id = %v, %v", ids, err)
	}
	args.IDs = nil
	ids, err := q.FwdOrdersByIDStream(ctx, args, func(yield func(int64, error) bool) {
		_ = yield(alice, nil) && yield(alice+1, nil)
	}, OfCustomer("bob"))
	if err != nil || !slices.Equal(ids, []int64{alice + 1}) {
		t.Errorf("stream by id = %v, %v", ids, err)
	}

	// The chunks of a stream get the options it was checked with, whatever happens to the caller's slice.
	opts := []FwdOrdersByIDOption{OfCustomer("bob")}
	ids, err = q.FwdOrdersByIDStream(ctx, args, func(yield func(int64, error) bool) {
		opts[0] = nil
		_ = yield(alice+1, nil)
	}, opts...)
	if err != nil || !slices.Equal(ids, []int64{alice + 1}) {
		t.Errorf("stream with the slice changed = %v, %v", ids, err)
	}

	// A VALUES list beside a slice in a block.
	rows := []FwdKeepRow{{ID: alice, Customer: "alice", Total: 99}}
	if ids, err := q.ImportFwdOrdersKeeping(ctx, rows, Overwrite([]string{"bob"})); err != nil || !slices.Equal(ids, []int64{alice}) {
		t.Errorf("keeping = %v, %v", ids, err)
	}
	if ids, err := q.ImportFwdOrdersKeeping(ctx, rows, Overwrite([]string{"alice"})); err != nil || len(ids) != 0 {
		t.Errorf("kept = %v, %v", ids, err)
	}
	if ids, err := q.ImportFwdOrdersKeeping(ctx, nil); err != nil || ids != nil {
		t.Errorf("no rows = %v, %v", ids, err)
	}
	for _, rows := range [][]FwdKeepRow{nil, rows} {
		if _, err := q.ImportFwdOrdersKeeping(ctx, rows, nil); !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("nil option, %d rows: %v", len(rows), err)
		}
	}
}

// A column mask with a bit the statement does not have is rejected by a chunked form too, whether its rows
// come in key order or not.
func TestChunkedFormsCheckTheColumnMask(t *testing.T) {
	t.Parallel()
	_, q := setupE2EDB(t)
	rows := []BatchUserInput{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}
	// A projection passed as an option is checked with the options, also when nothing is inserted.
	if _, err := q.ImportFwdOrderPairs(context.Background(), nil, ImportFwdOrderPairsCols(1<<40)); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("no rows: %v", err)
	}
	for range 2 {
		if _, err := q.InsertUsersBatchReturning(context.Background(), rows, 1<<40); !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("rows %d first: %v", rows[0].ID, err)
		}
		_, err := runtime.AppendTo(nil, q.InsertUsersBatchReturningSeq(context.Background(), rows, 1<<40))
		if !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("rows %d first, iterator: %v", rows[0].ID, err)
		}
		slices.Reverse(rows)
	}
	// Rows for several chunks need a transaction: the mask is refused before one is begun.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := q.InsertUsersBatchReturning(canceled, make([]BatchUserInput, 40_000), 1<<40); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("several chunks: %v", err)
	}
}

// A nil option and an option passed twice are ErrInvalidArgument on every surface, and nothing is sent.
func TestOptionMisuse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, q := setupE2EDB(t)
	roles := WithRoles([]string{"admin"})
	cond := ForOrder(1)

	count := func() (n int) {
		t.Helper()
		if err := db.QueryRow("SELECT COUNT(*) FROM fwd_orders").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	bad := func(surface string, err error, want string) {
		t.Helper()
		if !errors.Is(err, runtime.ErrInvalidArgument) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument mentioning %q", surface, err, want)
		}
	}
	const twice, none = "WithRoles: option passed twice", "nil option"

	_, err := q.SearchUsersCoupled(ctx, roles, WithRoles(nil))
	bad("many", err, twice)
	_, err = q.SearchUsersCoupled(ctx, nil)
	bad("many, nil", err, none)
	_, err = q.CountUsersWithRoles(ctx, roles, roles)
	bad("one", err, twice)
	_, err = q.FwdSumQty(ctx, cond, cond)
	bad("one, block with a forwardable value", err, "ForOrder: option passed twice")

	yields := 0
	for _, err := range q.SearchUsersCoupledSeq(ctx, nil) {
		yields++
		bad("seq", err, none)
	}
	if yields != 1 {
		t.Errorf("seq yielded %d times", yields)
	}

	_, err = q.UsersFromCTEAndInSubquery(ctx, PageUsersQuery(PageUsersParams{Limit: 5}, nil), SubUserIDsByScoreQuery(0))
	bad("composed query", err, none)
	_, err = q.SearchUsersCoupled(ctx, WithOrg([]string{"pro"}, SubOrgsByMinIDQuery(1, OnlyActive(1), OnlyActive(1))))
	bad("query composed inside an option", err, "OnlyActive: option passed twice")

	rows := []FwdOrderRow{{Customer: "a", Total: 1}}
	skip := SkipConflicts()
	_, err = q.ImportFwdOrders(ctx, rows, skip, skip)
	bad("exec", err, "SkipConflicts: option passed twice")
	_, err = q.ImportFwdOrders(ctx, nil, nil)
	bad("empty VALUES", err, none)
	consumed := false
	_, err = q.ImportFwdOrdersStream(ctx, func(yield func(FwdOrderRow, error) bool) {
		consumed = true
		yield(rows[0], nil)
	}, skip, skip)
	bad("stream", err, "SkipConflicts: option passed twice")
	_, err = q.ImportFwdOrderIDsStream(ctx, func(yield func(FwdOrderRow, error) bool) { consumed = true }, nil)
	bad("many stream, no rows", err, none)
	if consumed {
		t.Error("stream: the input was consumed")
	}
	_, err = q.ImportFwdOrderIDs(ctx, nil, nil)
	bad("many, empty VALUES", err, none)

	err = q.PipelineTx(ctx, nil, func(p *Pipeline) error {
		p.ImportFwdOrders(rows)
		p.ImportFwdOrders(rows, nil)
		return nil
	})
	bad("pipeline", err, none)
	pl := q.Pipeline(ctx)
	pl.ImportFwdOrders(rows)
	pl.ImportFwdOrders(nil, skip, skip)
	bad("pipeline, empty VALUES", pl.Flush(), "SkipConflicts: option passed twice")
	pl = q.Pipeline(ctx)
	pl.ImportFwdOrders(rows)
	pl.FwdSumQty(ForOrderArg(runtime.Val(int64(1))), cond)
	bad("pipeline, plain and forwarding constructor", pl.Flush(), "ForOrder: option passed twice")

	pl = q.Pipeline(ctx)
	pl.ImportFwdOrders(rows)
	pl.UsersFromCTEAndInSubquery(PageUsersQuery(PageUsersParams{Limit: 5}, nil), SubUserIDsByScoreQuery(0))
	bad("pipeline, composed query", pl.Flush(), none)

	if n := count(); n != 0 {
		t.Fatalf("%d rows written by calls with bad options", n)
	}
	if _, err := q.ImportFwdOrders(ctx, rows, skip); err != nil || count() != 1 {
		t.Fatalf("valid call: %v, %d rows", err, count())
	}
}

func TestOptionBehaviour(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, q := setupE2EDB(t)
	for i, role := range []string{"admin", "member", "admin"} {
		if _, err := q.CreateUser(ctx, int64(i+1), 1, role+"@x", role, 10, "bio"); err != nil {
			t.Fatal(err)
		}
	}
	admins := WithRoles([]string{"admin"})
	// One option value serves both statements that declare the block, any number of times.
	for range 2 {
		n, err := q.CountUsersWithRoles(ctx, admins)
		if err != nil || n != 2 {
			t.Fatalf("count = %d, %v", n, err)
		}
		rows, err := q.SearchUsersCoupled(ctx, admins)
		if err != nil || len(rows) != 2 || rows[0].Email == "" {
			t.Fatalf("rows = %+v, %v", rows, err)
		}
	}
	if n, err := q.CountUsersWithRoles(ctx); err != nil || n != 3 {
		t.Fatalf("count without options = %d, %v", n, err)
	}
	// Column masks are options too, and several add up.
	rows, err := q.SearchUsersCoupled(ctx, SearchUsersCoupledColID, admins, SearchUsersCoupledColEmail)
	if err != nil || len(rows) != 2 || rows[0].ID == 0 || rows[0].Email == "" {
		t.Fatalf("rows = %+v, %v", rows, err)
	}
	rows, err = q.SearchUsersCoupled(ctx, SearchUsersCoupledColEmail)
	if err != nil || len(rows) != 3 || rows[0].ID != 0 || rows[0].Email == "" {
		t.Fatalf("rows = %+v, %v", rows, err)
	}
	// An iterator keeps the opts slice, like any slice argument, and applies it each time it runs.
	opts := []SearchUsersCoupledOption{admins}
	var seq iter.Seq2[SearchUsersCoupledRow, error] = q.SearchUsersCoupledSeq(ctx, opts...)
	if got, err := runtime.AppendTo(nil, seq); err != nil || len(got) != 2 {
		t.Fatalf("rows = %+v, %v", got, err)
	}
	opts[0] = WithRoles([]string{"member"})
	got, err := runtime.AppendTo(nil, seq)
	if err != nil || len(got) != 1 {
		t.Fatalf("rows = %+v, %v", got, err)
	}
	// Each combination of options is its own statement, whatever the order they are passed in.
	org := WithOrg([]string{"enterprise"}, SubOrgsByMinIDQuery(1))
	a := rt.QuerySQL(SearchUsersCoupledQuery(org, admins), rt.DialectQuestion)
	b := rt.QuerySQL(SearchUsersCoupledQuery(admins, org), rt.DialectQuestion)
	if a != b || a == rt.QuerySQL(SearchUsersCoupledQuery(admins), rt.DialectQuestion) {
		t.Fatalf("variants:\n%s\n%s", a, b)
	}
}

// A block's value can be forwarded from an earlier operation of a pipeline.
func TestOptionForwardedValue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, q := setupE2EDB(t)
	var one, none, all *runtime.RowFuture[int64]
	var order *runtime.RowFuture[int64]
	err := q.PipelineTx(ctx, nil, func(p *Pipeline) error {
		order = p.FwdInsertOrder("alice", 10)
		p.FwdInsertLine(order.Arg(), "a", 5).AssertRows(1)
		p.FwdInsertLine(runtime.Val(int64(77)), "b", 2).AssertRows(1)
		one = p.FwdSumQty(ForOrderArg(order.Arg()))
		none = p.FwdSumQty(ForOrder(12345))
		all = p.FwdSumQty()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for want, f := range map[int64]*runtime.RowFuture[int64]{5: one, 0: none, 7: all} {
		if got, err := f.Get(); err != nil || got != want {
			t.Errorf("sum = %d, %v; want %d", got, err, want)
		}
	}
	id, _ := order.Get()
	if n, err := q.FwdSumQty(ctx, ForOrder(id)); err != nil || n != 5 {
		t.Fatalf("sequential sum = %d, %v", n, err)
	}
}
