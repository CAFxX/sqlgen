package runtime

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

// An ordered SELECT that the PostgreSQL flavor wraps (a derived table for its branch gates, the guard CTE
// for an assertion, a recorded condition or a forwarded value) numbers its rows in the order of its own
// ORDER BY, and the wrapper sorts by that number: SQL leaves the order of a derived table's / CTE's rows
// unspecified (CockroachDB does not keep it). A shape that cannot number its rows is not rendered (the
// pipeline runs sequentially), never sent unordered.
func TestWrappedOrderedSelectCarriesItsOrder(t *testing.T) {
	static := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, OrdinalOrder: "(SUM(score)) DESC, k",
		Segments: []string{"SELECT k, SUM(score) AS total ", "FROM t WHERE org = ", " GROUP BY k ORDER BY total DESC, k"},
		Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}}
	dynamic := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, OrderCols: []string{"score", "id"}, OrdinalOrderCols: []string{"(a.score)", "id"},
		Segments: []string{"SELECT id, a.score ", "FROM t a WHERE ", " ORDER BY ", " LIMIT ", ""},
		Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotSeek}, {Kind: SlotOrder}, {Kind: SlotScalar}}}
	gates := []BranchGate{{CondID: 1, WantTrue: true}}
	rows := &PipelineCond{Kind: CondRowsGt}
	shapes := []struct {
		name  string
		in    RenderInput
		dec   OpDecorators
		outer string // the wrapper's ORDER BY; "" when the statement is not wrapped
	}{
		{"plain", RenderInput{}, OpDecorators{AssertRows: -1}, ""},
		{"gated", RenderInput{BranchGates: gates}, OpDecorators{AssertRows: -1}, " ORDER BY _sqlgen_if._sqlgen_n"},
		{"asserted", RenderInput{}, OpDecorators{AssertRows: 2}, " ORDER BY _r._sqlgen_n"},
		{"condition", RenderInput{}, OpDecorators{AssertRows: -1, ProduceCond: rows, CondID: 3}, " ORDER BY _r._sqlgen_n"},
		{"leaf record", RenderInput{}, OpDecorators{AssertRows: -1, LeafRecs: []ProducedCond{{CondID: 4, Cond: rows}}}, " ORDER BY _r._sqlgen_n"},
		{"forwarded value", RenderInput{}, OpDecorators{AssertRows: -1, ValRecs: []ValRec{{ID: 5, Col: "k"}}}, " ORDER BY _r._sqlgen_n"},
		{"gated+asserted+colpred", RenderInput{BranchGates: gates, ColPreds: []ColPred{{SQL: "k > ?", Args: []any{1}}}}, OpDecorators{AssertRows: 1}, " ORDER BY _r._sqlgen_n"},
	}
	for _, d := range []struct {
		name, window string
		desc         *QueryDescriptor
		spec         uint64
	}{
		{"static", "(SUM(score)) DESC, k", static, 0},
		{"dynamic", "id DESC, (a.score) ASC", dynamic, 5 | 2<<orderTermBits},
	} {
		for _, sh := range shapes {
			in := sh.in
			in.OrderSpec = d.spec
			sql := renderPipelineOp(t, DialectDollar, d.desc, in, sh.dec)
			col := ", ROW_NUMBER() OVER (ORDER BY " + d.window + ") AS _sqlgen_n "
			if sh.outer == "" {
				if strings.Contains(sql, "_sqlgen_n") {
					t.Errorf("%s/%s: an unwrapped statement keeps its own ORDER BY, no ordinal:\n%s", d.name, sh.name, sql)
				}
				continue
			}
			if strings.Count(sql, col) != 1 || !strings.HasSuffix(sql, sh.outer) || strings.Count(sql, "ORDER BY _") != 1 {
				t.Errorf("%s/%s: want the ordinal %q once and the wrapper sorted by it (%q):\n%s", d.name, sh.name, col, sh.outer, sql)
			}
			// the column follows the WhereCol columns: the scanner drops the last column
			if i, j := strings.Index(sql, "_sqlgen_wc1"), strings.Index(sql, col); i > j {
				t.Errorf("%s/%s: the ordinal precedes a WhereCol column:\n%s", d.name, sh.name, sql)
			}
		}
	}

	// unordered: never numbered
	unordered := *static
	unordered.TopOrderBy = false
	if sql := renderPipelineOp(t, DialectDollar, &unordered, RenderInput{BranchGates: gates}, OpDecorators{AssertRows: 1}); strings.Contains(sql, "_sqlgen_n") {
		t.Errorf("unordered statement numbered:\n%s", sql)
	}
}

func TestWrappedOrderedSelectWithoutOrdinalRunsSequentially(t *testing.T) {
	noOrdinal := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true,
		Segments: []string{"SELECT k ", "FROM t ORDER BY 1"}, Slots: []Slot{{Kind: SlotColPreds}}}
	noSlot := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true, OrdinalOrder: "k",
		Segments: []string{"SELECT k FROM t UNION SELECT k FROM u ORDER BY k"}}
	for name, desc := range map[string]*QueryDescriptor{"no OrdinalOrder": noOrdinal, "no SlotColPreds": noSlot} {
		for shape, op := range map[string]PipelineOp{
			"gated":    {Desc: desc, Input: RenderInput{BranchGates: []BranchGate{{CondID: 1}}}, Decorators: OpDecorators{AssertRows: -1}},
			"asserted": {Desc: desc, Decorators: OpDecorators{AssertRows: 1}},
		} {
			ops := []PipelineOp{{Desc: &QueryDescriptor{StmtVerb: VerbSelect, Segments: []string{"SELECT 1"}}, Decorators: OpDecorators{AssertRows: 1}}, op}
			if err := renderPipelineBatch(DialectDollar, nil, ops); !errors.Is(err, ErrWireNotApplicable) {
				t.Errorf("%s/%s: err = %v, want ErrWireNotApplicable", name, shape, err)
			}
		}
		// unwrapped, it is sent as is
		ops := []PipelineOp{{Desc: desc, Decorators: OpDecorators{AssertRows: -1}}}
		if err := renderPipelineBatch(DialectDollar, nil, ops); err != nil || strings.Contains(ops[0].SQL, "_sqlgen_n") {
			t.Errorf("%s/plain: err = %v, SQL %q", name, err, ops[0].SQL)
		}
	}
}

func TestWireRowScannerDropsTheOrdinal(t *testing.T) {
	ctx := context.Background()
	ordered := &QueryDescriptor{StmtVerb: VerbSelect, TopOrderBy: true}
	for _, tc := range []struct {
		name     string
		desc     *QueryDescriptor
		cols     []string
		row      []driver.Value
		preds    int
		wantFail bool
	}{
		{"ordinal", ordered, []string{"id", "_sqlgen_n"}, []driver.Value{int64(7), int64(1)}, 0, false},
		{"colpred+ordinal", ordered, []string{"id", "_sqlgen_wc1", "_sqlgen_n"}, []driver.Value{int64(7), int64(0), int64(1)}, 1, true},
		{"ordered, not wrapped", ordered, []string{"id"}, []driver.Value{int64(7)}, 0, false},
		{"colpred, not wrapped", ordered, []string{"id", "_sqlgen_wc1"}, []driver.Value{int64(7), int64(1)}, 1, false},
		{"unordered", &QueryDescriptor{StmtVerb: VerbSelect}, []string{"id"}, []driver.Value{int64(7)}, 0, false},
	} {
		op := &PipelineOp{Desc: tc.desc, colFail: make([]bool, tc.preds)}
		for range tc.preds {
			op.Input.ColPreds = append(op.Input.ColPreds, ColPred{SQL: "id > 1"})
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
