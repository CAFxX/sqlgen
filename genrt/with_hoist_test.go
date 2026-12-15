package genrt

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// A statement whose top-level WITH holds a data-modifying CTE cannot be nested in the wrapper's own CTE
// (PostgreSQL accepts such a WITH only at the top level of a statement): the wrapper hoists the statement's
// CTE list, and a statement that cannot be hoisted or gated runs sequentially instead.

// withDesc builds a statement "WITH ins AS (INSERT INTO a (id) VALUES (<arg>) RETURNING id)<sep><main>", classified
// as the generator classifies it.
func withDesc(verb StmtVerb, main string, returning bool) *QueryDescriptor {
	cteTail := ") RETURNING id)"
	return &QueryDescriptor{
		StmtVerb: verb, HasReturning: returning, DataModCTE: true, Ungatable: UngatableDataModCTE,
		HoistWith: true, WithSeg: 1, WithEnd: len(cteTail), WithMain: len(cteTail) + 1,
		Segments: []string{"WITH ins AS (INSERT INTO a (id) VALUES (", cteTail + "\n" + main},
		Slots:    []Slot{{Kind: SlotScalar}},
	}
}

func TestDataModifyingWithIsHoistedIntoTheWrapper(t *testing.T) {
	t.Parallel()
	two := int64(2)
	cond := &PipelineCond{kind: condRowsGt, threshold: 0}
	for _, tc := range []struct {
		name string
		desc *QueryDescriptor
		dec  OpDecorators
		want []string // fragments in order
	}{
		{"select+assert", withDesc(VerbSelect, "SELECT id FROM ins", false), OpDecorators{AssertRows: two},
			[]string{"WITH ins AS (INSERT INTO a (id) VALUES ($1) RETURNING id), _sqlgen_op AS (SELECT id FROM ins), _sqlgen_chk AS (", "FROM _sqlgen_op)"}},
		{"insert+returning+cond", withDesc(VerbInsert, "INSERT INTO b (id) SELECT id FROM ins RETURNING id", true), OpDecorators{AssertRows: -1, ProduceCond: cond, CondID: 3},
			[]string{"WITH ins AS (INSERT INTO a (id) VALUES ($1) RETURNING id), _sqlgen_op AS (INSERT INTO b (id) SELECT id FROM ins RETURNING id), _sqlgen_cond AS (", "FROM _sqlgen_op)"}},
		{"exec+assert", withDesc(VerbInsert, "INSERT INTO b (id) SELECT id FROM ins", false), OpDecorators{AssertRows: two},
			[]string{"WITH ins AS (INSERT INTO a (id) VALUES ($1) RETURNING id), _sqlgen_op AS (INSERT INTO b (id) SELECT id FROM ins RETURNING 1), _sqlgen_chk AS ("}},
		{"forwarded value", withDesc(VerbSelect, "SELECT id FROM ins", false), OpDecorators{AssertRows: -1, ValRecs: []ValRec{{ID: 5, Col: "id"}}},
			[]string{"WITH ins AS (INSERT INTO a (id) VALUES ($1) RETURNING id), _sqlgen_op AS (SELECT id FROM ins), _sqlgen_v5 AS (SELECT set_config("}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sql := renderPipelineOp(t, DialectDollar, tc.desc, RenderInput{}, tc.dec)
			at := 0
			for _, frag := range tc.want {
				i := strings.Index(sql[at:], frag)
				if i < 0 {
					t.Fatalf("%q missing (after offset %d) in\n%s", frag, at, sql)
				}
				at += i + len(frag)
			}
			if n := strings.Count(sql, "WITH "); n != 1 {
				t.Errorf("%d WITH keywords, want exactly one top-level WITH:\n%s", n, sql)
			}
		})
	}
}

func TestDataModifyingWithThatCannotBeHoistedOrGatedRunsSequentially(t *testing.T) {
	t.Parallel()
	two := int64(2)
	unhoistable := withDesc(VerbSelect, "SELECT id FROM ins", false)
	unhoistable.HoistWith = false
	gates := []BranchGate{{CondID: 1, WantTrue: true}}
	for _, tc := range []struct {
		name string
		desc *QueryDescriptor
		in   RenderInput
		dec  OpDecorators
	}{
		{"not hoistable, asserted", unhoistable, RenderInput{}, OpDecorators{AssertRows: two}},
		{"gated", withDesc(VerbSelect, "SELECT id FROM ins", false), RenderInput{BranchGates: gates}, OpDecorators{AssertRows: -1}},
		{"gated, asserted", withDesc(VerbSelect, "SELECT id FROM ins", false), RenderInput{BranchGates: gates}, OpDecorators{AssertRows: two}},
		{"gated exec", withDesc(VerbInsert, "INSERT INTO b (id) SELECT id FROM ins", false), RenderInput{BranchGates: gates}, OpDecorators{AssertRows: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ops := []PipelineOp{{Desc: tc.desc, Input: tc.in, Decorators: tc.dec}}
			err := renderPipelineBatch(context.Background(), nil, DialectDollar, nil, nil, ops)
			if !errors.Is(err, ErrWireNotApplicable) {
				t.Fatalf("err = %v, want ErrWireNotApplicable", err)
			}
			if !strings.Contains(err.Error(), FallbackStatement.String()) {
				t.Errorf("err = %v, want the %q reason", err, FallbackStatement)
			}
		})
	}
	// a read-only WITH keeps its nested form, gated or not
	ro := withDesc(VerbSelect, "SELECT id FROM ins", false)
	ro.DataModCTE, ro.HoistWith, ro.Ungatable = false, false, GateOK
	if sql := renderPipelineOp(t, DialectDollar, ro, RenderInput{}, OpDecorators{AssertRows: two}); !strings.Contains(sql, "WITH _sqlgen_op AS (WITH ins AS (") {
		t.Errorf("a read-only WITH changed shape:\n%s", sql)
	}
}
