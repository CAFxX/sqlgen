package sqlgen_test

import (
	"context"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// BenchmarkPipelineArg measures queueing operations whose parameters are declared Arg[T]: values and
// forwarded values, alone (queue) and with the flush of a read-only pipeline.
func BenchmarkPipelineArg(b *testing.B) {
	ctx := context.Background()
	_, q := setupE2EDB(b)
	queue := func(p *Pipeline) *runtime.RowFuture[int64] {
		sum := p.FwdSumQty(ForOrderArg(runtime.Val(int64(1))))
		p.FwdSumQty(ForOrderArg(sum.Arg()))
		return p.FwdCountLines(FwdCountLinesPipelineParams{OrderID: sum.Arg()})
	}
	b.Run("queue", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			queue(q.Pipeline(ctx))
		}
	})
	b.Run("flush", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p := q.Pipeline(ctx)
			n := queue(p)
			if err := p.Flush(); err != nil {
				b.Fatal(err)
			}
			if _, err := n.Get(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
