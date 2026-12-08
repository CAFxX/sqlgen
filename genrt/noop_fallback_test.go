package genrt

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// An operation with nothing to send that a condition, or an assertion inside an If arm, depends on cannot be
// resolved before the batch is sent: the pipeline runs statement by statement, and both the counters and the
// error of a Queries that requires the wire say that this is why.
func TestNoOpSomethingDependsOnIsTheReportedFallback(t *testing.T) {
	t.Parallel()
	for name, queue := range map[string]func(p *Pipeline){
		"a condition": func(p *Pipeline) {
			p.If(p.QueueExecNoop().Found(), func(p *Pipeline) { queueTestExec(p) })
		},
		"an assertion inside an arm": func(p *Pipeline) {
			p.If(queueTestExec(p).Found(), func(p *Pipeline) { p.QueueExecNoop().AssertRows(0) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := func(opts ...CacheOption) (CacheStats, error) {
				cache := NewStmtCache(opts...)
				t.Cleanup(func() { _ = cache.Close() })
				cfg := &mockDriverConfig{enableWireTx: true}
				err := pipelineTx(context.Background(), newMockDB(t, cfg), cache, nil, nil, func(p *Pipeline) error {
					queue(p)
					return nil
				})
				if n := cfg.wireTxCalls.Load(); n != 0 {
					t.Errorf("%d batches reached the wire driver", n)
				}
				return cache.Stats(), err
			}
			if st, err := run(); err != nil || st.FallbackReasons[FallbackStatement] != 1 || reasonSum(st) != 1 {
				t.Fatalf("err = %v, stats = %+v; want one fallback for the statement", err, st)
			}
			_, err := run(WithWire(WireRequired))
			var required *WireRequiredError
			if !errors.As(err, &required) || required.Reason != FallbackStatement || !strings.Contains(required.Detail, "nothing to send") {
				t.Fatalf("err = %v, want a WireRequiredError that names the operation with nothing to send", err)
			}
		})
	}
}
