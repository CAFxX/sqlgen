package clearing

import (
	"context"
	"errors"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// A nil iterator or callback is reported as runtime.ErrNilArgument before the database is touched.
func TestNilIteratorAndCallbackArgumentsAreErrors(t *testing.T) {
	t.Parallel()
	q := New(nil)
	ctx := context.Background()
	_, stream := q.ApplyMarginSettlementsStream(ctx, nil)
	var seqErr error
	for _, err := range q.IngestOrdersStreamSeq(ctx, nil, 0) {
		seqErr = err
	}
	_, manyStream := q.IngestOrdersStream(ctx, nil, 0)
	var sliceSeqErr error
	for _, err := range q.CancelOrdersByIDsStreamSeq(ctx, 1, 1, nil) {
		sliceSeqErr = err
	}
	for name, err := range map[string]error{
		"1D StreamSeq":   sliceSeqErr,
		"many StreamSeq": seqErr,
		"many Stream":    manyStream,
		"Stream":         stream,
		"InTx":           q.InTx(ctx, nil, nil),
		"PipelineTx":     q.PipelineTx(ctx, nil, nil),
	} {
		if !errors.Is(err, runtime.ErrNilArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrNilArgument", name, err)
		}
	}
}
