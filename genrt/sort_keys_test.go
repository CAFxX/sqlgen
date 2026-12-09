package genrt

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

// An ordered SELECT that the PostgreSQL flavor wraps (a derived table for its branch gates, the guard CTE
// for an assertion, a recorded condition or a forwarded value) returns its sort keys as extra columns, and
// the wrapper sorts by them: SQL leaves the order of a derived table's / CTE's rows unspecified (CockroachDB
// does not keep it). The statement keeps its own ORDER BY (and LIMIT). A shape without sort keys is not
// rendered (the pipeline runs sequentially), never sent unordered.
func TestWrappedOrderedSelectCarriesItsSortKeys(t *testing.T) {
	t.Parallel()
	static := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, SortKeys: []string{"(SUM(score))", "k"}, SortKeyMods: []string{"DESC", ""},
		Segments: []string{"SELECT k, SUM(score) AS total ", "FROM t WHERE org = ", " GROUP BY k ORDER BY total DESC, k"},
		Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}}
	dynamic := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, OrderCols: []string{"score", "id"}, SortKeys: []string{"(a.score)", "id"},
		Segments: []string{"SELECT id, a.score ", "FROM t a WHERE ", " ORDER BY ", " LIMIT ", ""},
		Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotSeek}, {Kind: SlotOrder}, {Kind: SlotScalar}}}
	gates := []BranchGate{{CondID: 1, WantTrue: true}}
	rows := &PipelineCond{kind: condRowsGt}
	shapes := []struct {
		name  string
		in    RenderInput
		dec   OpDecorators
		alias string // the wrapper sorting by the keys; "" when the statement is not wrapped
	}{
		{"plain", RenderInput{}, OpDecorators{AssertRows: -1}, ""},
		{"gated", RenderInput{BranchGates: gates}, OpDecorators{AssertRows: -1}, "_sqlgen_if"},
		{"asserted", RenderInput{}, OpDecorators{AssertRows: 2}, "_r"},
		{"condition", RenderInput{}, OpDecorators{AssertRows: -1, ProduceCond: rows, CondID: 3}, "_r"},
		{"leaf record", RenderInput{}, OpDecorators{AssertRows: -1, LeafRecs: []ProducedCond{{CondID: 4, Cond: rows}}}, "_r"},
		{"forwarded value", RenderInput{}, OpDecorators{AssertRows: -1, ValRecs: []ValRec{{ID: 5, Col: "k"}}}, "_r"},
		{"gated+asserted+colpred", RenderInput{BranchGates: gates, ColPreds: []ColPred{{SQL: markPred("k > ?"), Args: []any{1}}}}, OpDecorators{AssertRows: 1}, "_r"},
	}
	for _, d := range []struct {
		name, cols, outer string // outer: the wrapper's ORDER BY, with A for its alias
		desc              *QueryDescriptor
		spec              Order
	}{
		{"static", ", (SUM(score)) AS _sqlgen_k0, k AS _sqlgen_k1 ", " ORDER BY A._sqlgen_k0 DESC, A._sqlgen_k1", static, 0},
		{"dynamic", ", (a.score) AS _sqlgen_k0, id AS _sqlgen_k1 ", " ORDER BY A._sqlgen_k1 DESC, A._sqlgen_k0 ASC", dynamic, 5 | 2<<orderTermBits},
	} {
		for _, sh := range shapes {
			in := sh.in
			in.OrderSpec = d.spec
			sql := renderPipelineOp(t, DialectDollar, d.desc, in, sh.dec)
			if sh.alias == "" {
				if strings.Contains(sql, "_sqlgen_k") {
					t.Errorf("%s/%s: an unwrapped statement keeps its own ORDER BY, no sort keys:\n%s", d.name, sh.name, sql)
				}
				continue
			}
			outer := strings.ReplaceAll(d.outer, "A.", sh.alias+".")
			if strings.Count(sql, d.cols) != 1 || !strings.HasSuffix(sql, outer) || strings.Count(sql, "ORDER BY _") != 1 {
				t.Errorf("%s/%s: want the keys %q once and the wrapper sorted by them (%q):\n%s", d.name, sh.name, d.cols, outer, sql)
			}
			// the keys follow the WhereCol columns: the scanner drops the last columns
			if i, j := strings.Index(sql, "_sqlgen_wc1"), strings.Index(sql, d.cols); i > j {
				t.Errorf("%s/%s: the keys precede a WhereCol column:\n%s", d.name, sh.name, sql)
			}
		}
	}

	// unordered: no keys
	unordered := cloneDesc(static)
	unordered.TopOrderBy = false
	if sql := renderPipelineOp(t, DialectDollar, unordered, RenderInput{BranchGates: gates}, OpDecorators{AssertRows: 1}); strings.Contains(sql, "_sqlgen_k") {
		t.Errorf("unordered statement sorted:\n%s", sql)
	}
}

func TestWrappedOrderedSelectWithoutSortKeysRunsSequentially(t *testing.T) {
	t.Parallel()
	noKeys := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true,
		Segments: []string{"SELECT k ", "FROM t ORDER BY 1"}, Slots: []Slot{{Kind: SlotColPreds}}}
	noSlot := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, SortKeys: []string{"k"}, SortKeyMods: []string{""},
		Segments: []string{"SELECT k FROM t UNION SELECT k FROM u ORDER BY k"}}
	for name, desc := range map[string]*QueryDescriptor{"no SortKeys": noKeys, "no SlotColPreds": noSlot} {
		for shape, op := range map[string]PipelineOp{
			"gated":    {Desc: desc, Input: RenderInput{BranchGates: []BranchGate{{CondID: 1}}}, Decorators: OpDecorators{AssertRows: -1}},
			"asserted": {Desc: desc, Decorators: OpDecorators{AssertRows: 1}},
		} {
			ops := []PipelineOp{{Desc: &QueryDescriptor{StmtVerb: VerbSelect, Segments: []string{"SELECT 1"}}, Decorators: OpDecorators{AssertRows: 1}}, op}
			if err := renderPipelineBatch(context.Background(), nil, DialectDollar, nil, nil, ops); !errors.Is(err, ErrWireNotApplicable) {
				t.Errorf("%s/%s: err = %v, want ErrWireNotApplicable", name, shape, err)
			}
		}
		// unwrapped, it is sent as is
		ops := []PipelineOp{{Desc: desc, Decorators: OpDecorators{AssertRows: -1}}}
		if err := renderPipelineBatch(context.Background(), nil, DialectDollar, nil, nil, ops); err != nil || strings.Contains(ops[0].SQL, "_sqlgen_k") {
			t.Errorf("%s/plain: err = %v, SQL %q", name, err, ops[0].SQL)
		}
	}
}

func TestWireRowScannerDropsTheSortKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ordered := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, SortKeys: []string{"k", "id"}, SortKeyMods: []string{"", ""}}
	for _, tc := range []struct {
		name     string
		desc     *QueryDescriptor
		cols     []string
		row      []driver.Value
		preds    int
		wantFail bool
	}{
		{"keys", ordered, []string{"id", "_sqlgen_k0", "_sqlgen_k1"}, []driver.Value{int64(7), "x", int64(7)}, 0, false},
		{"colpred+keys", ordered, []string{"id", "_sqlgen_wc1", "_sqlgen_k0", "_sqlgen_k1"}, []driver.Value{int64(7), int64(0), nil, int64(7)}, 1, true},
		{"ordered, not wrapped", ordered, []string{"id"}, []driver.Value{int64(7)}, 0, false},
		{"colpred, not wrapped", ordered, []string{"id", "_sqlgen_wc1"}, []driver.Value{int64(7), int64(1)}, 1, false},
		{"unordered", &QueryDescriptor{StmtVerb: VerbSelect}, []string{"id"}, []driver.Value{int64(7)}, 0, false},
	} {
		op := &PipelineOp{Desc: tc.desc, colFail: make([]bool, tc.preds)}
		for range tc.preds {
			op.Input.ColPreds = append(op.Input.ColPreds, ColPred{SQL: markPred("id > 1")})
		}
		rows, err := rowsFromDriverRows(ctx, &mockRows{cfg: &mockDriverConfig{}, cols: tc.cols, data: [][]driver.Value{tc.row}})
		if err != nil {
			t.Fatal(err)
		}
		sc := newWireRowScanner(rows, op)
		var id int64
		if !rows.Next() {
			t.Fatalf("%s: no row", tc.name)
		}
		if err := sc.Scan(&id); err != nil || id != 7 {
			t.Errorf("%s: Scan = %v, id %d", tc.name, err, id)
		}
		if tc.preds > 0 && op.colFail[0] != tc.wantFail {
			t.Errorf("%s: colFail = %v, want %v", tc.name, op.colFail[0], tc.wantFail)
		}
		_ = rows.Close()
	}
}
