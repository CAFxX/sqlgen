package genrt

import (
	"context"
	"strconv"
	"strings"
	"testing"
)

// The size reserved for an operation that uses forwarded values covers its SQL and its guard statement however
// many values it takes and however deep in If arms it sits. The slack of one value or of the statement's own
// text would hide an error in what is reserved per value or per gate, so both grow large here.
func TestPropertyEstimateCoversManyForwardedValuesAndGates(t *testing.T) {
	t.Parallel()
	for _, values := range []int{1, 2, 7, 64, 300} {
		for _, depth := range []int{0, 1, 5, 32, 64} {
			consumer := &QueryDescriptor{Name: "C", StmtID: 107, StmtVerb: VerbUpdate, Segments: []string{"UPDATE t SET a = "}}
			types := make([]string, values)
			for i := range values {
				consumer.Slots = append(consumer.Slots, Slot{Kind: SlotScalar})
				consumer.Segments = append(consumer.Segments, "+")
				types[i] = "t" + strconv.Itoa(i+1)
			}
			consumer.Segments[values] = ""
			consumer.Slots = append(consumer.Slots, Slot{Kind: SlotBranchGuardWhere})
			consumer.Segments = append(consumer.Segments, "")

			p := fwdPipeline(EnginePostgres)
			gate := fwdRow(p, fwdGetOrder, "gate")
			args := make([]any, values)
			producers := make([]*RowFuture[int64], values)
			for i := range producers {
				producers[i] = fwdRow(p, fwdGetOrder, "value")
			}
			var queue func(p *Pipeline, depth int)
			queue = func(p *Pipeline, depth int) {
				if depth > 0 {
					p.If(gate.Found(), func(p *Pipeline) { queue(p, depth-1) })
					return
				}
				for i, producer := range producers {
					args[i] = bound(p, producer.Arg())
				}
				fwdExec(p, consumer, args...)
			}
			queue(p, depth)
			ops := fwdOps(p)
			if err := renderPipelineBatch(context.Background(), &fakeDescriber{}, DialectDollar, nil, nil, ops); err != nil {
				t.Fatalf("%d values, depth %d: %v", values, depth, err)
			}
			op := &ops[len(ops)-1]
			if got := strings.Count(op.CheckSQL, wireRefMarker); got != values || len(op.Input.BranchGates) != depth {
				t.Fatalf("%d values, depth %d: the operation checks %d values under %d gates", values, depth, got, len(op.Input.BranchGates))
			}
			if rendered, estimate := len(op.SQL)+len(op.CheckSQL), estimateWireOpBytes(op, types); estimate < rendered {
				t.Errorf("%d values, depth %d: estimate %d < %d bytes rendered", values, depth, estimate, rendered)
			}
		}
	}
}
