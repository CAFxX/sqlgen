package genrt

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// The assertion and condition guards are CTEs with side effects (an error, set_config). PostgreSQL
// removes a CTE whose output the statement never uses, so EVERY guard must be referenced by the final
// SELECT of EVERY statement shape: verb x result columns x assertion x condition(s) x branch gates.
// This test pins that structurally; the real-engine matrix (internal/integration/wire_guard_test.go) proves the
// planner honours it.

var guardCTERe = regexp.MustCompile(`, (_sqlgen_(?:chk|cond|x\d+|l\d+)) AS \(`)

func guardTail(sql string) string {
	const endOfGuardCTE = "AS _ok FROM _sqlgen_op)"
	i := strings.LastIndex(sql, endOfGuardCTE)
	if i < 0 {
		return ""
	}
	return sql[i+len(endOfGuardCTE):]
}

func TestEveryGuardCTEIsReferencedByTheFinalSelect(t *testing.T) {
	t.Parallel()
	descs := map[string]*QueryDescriptor{
		"select":           {StmtVerb: VerbSelect, Segments: []string{"SELECT id FROM t WHERE id = ", ""}, Slots: []Slot{{Kind: SlotScalar}}},
		"update":           {StmtVerb: VerbUpdate, Segments: []string{"UPDATE t SET v = ", "", ""}, Slots: []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardWhere}}},
		"update-returning": {StmtVerb: VerbUpdate, HasReturning: true, Segments: []string{"UPDATE t SET v = ", "", " RETURNING id"}, Slots: []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardWhere}}},
		"delete":           {StmtVerb: VerbDelete, Segments: []string{"DELETE FROM t WHERE ", "id = ", "", ""}, Slots: []Slot{{Kind: SlotBranchGuardOpen}, {Kind: SlotScalar}, {Kind: SlotBranchGuardClose}}},
		"insert":           {StmtVerb: VerbInsert, Segments: []string{"INSERT INTO t (id) ", "", "", ""}, Slots: []Slot{{Kind: SlotInsertValuesOpen}, {Kind: SlotScalar}, {Kind: SlotInsertValuesClose}}},
	}
	rows := func(k condKind, n int64) *PipelineCond { return &PipelineCond{kind: k, threshold: n} }
	condShapes := map[string]func() (*PipelineCond, []ProducedCond){
		"none":   func() (*PipelineCond, []ProducedCond) { return nil, nil },
		"single": func() (*PipelineCond, []ProducedCond) { return rows(condRowsGt, 0), nil },
		"single+x": func() (*PipelineCond, []ProducedCond) {
			return rows(condRowsGt, 0), []ProducedCond{{CondID: 7, Cond: rows(condRowsEq, 1)}}
		},
		"single+2x": func() (*PipelineCond, []ProducedCond) {
			return rows(condRowsGt, 0), []ProducedCond{{CondID: 7, Cond: rows(condRowsEq, 1)}, {CondID: 8, Cond: rows(condRowsLt, 5)}}
		},
		"colpred": func() (*PipelineCond, []ProducedCond) {
			return &PipelineCond{kind: condColPred, col: 1}, nil
		},
		"recorded": func() (*PipelineCond, []ProducedCond) {
			return &PipelineCond{kind: condOr, left: &PipelineCond{kind: condRowsEq, recorded: 30, op: &PipelineOp{}}, right: rows(condRowsGt, 0)}, nil
		},
		"not(and)": func() (*PipelineCond, []ProducedCond) {
			return &PipelineCond{kind: condNot, left: &PipelineCond{kind: condAnd, left: rows(condRowsGt, 0), right: rows(condRowsLe, 3)}}, nil
		},
	}
	for dn, desc := range descs {
		for cn, mk := range condShapes {
			for _, assert := range []int64{-1, 0, 1} {
				for _, nLeaf := range []int{0, 1, 2} {
					for _, nGates := range []int{0, 2} {
						name := fmt.Sprintf("%s/%s/assert=%d/leafrecs=%d/gates=%d", dn, cn, assert, nLeaf, nGates)
						cond, extra := mk()
						dec := OpDecorators{AssertRows: assert, ProduceCond: cond, CondID: 3, ExtraConds: extra}
						for l := 0; l < nLeaf; l++ { // records of leaves of conditions rooted in later operations
							dec.LeafRecs = append(dec.LeafRecs, ProducedCond{CondID: 40 + l, Cond: &PipelineCond{kind: condRowsEq, op: &PipelineOp{}, threshold: int64(l)}})
						}
						var gates []BranchGate
						for g := 0; g < nGates; g++ {
							gates = append(gates, BranchGate{CondID: 20 + g, WantTrue: g%2 == 0})
						}
						sql := renderPipelineOp(t, DialectDollar, desc, RenderInput{BranchGates: gates}, dec)
						guards := guardCTERe.FindAllStringSubmatch(sql, -1)
						want := nLeaf
						if assert >= 0 {
							want++
						}
						if cond != nil {
							want += 1 + len(extra)
						}
						if len(guards) != want {
							t.Errorf("%s: %d guard CTEs rendered, want %d:\n%s", name, len(guards), want, sql)
							continue
						}
						tail := guardTail(sql)
						for _, g := range guards {
							if !strings.Contains(tail, "(SELECT _ok FROM "+g[1]+")") {
								t.Errorf("%s: guard %s is not referenced by the final SELECT (the planner may prune it):\n%s", name, g[1], sql)
							}
						}
					}
				}
			}
		}
	}
}
