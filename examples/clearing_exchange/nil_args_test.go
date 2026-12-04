package clearing_exchange

import (
	"context"
	"errors"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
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
	for name, err := range map[string]error{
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

// An Order that repeats a column makes argument expansion fail with ErrInvalidArgument.
func TestInvalidOrderFailsArgumentExpansion(t *testing.T) {
	t.Parallel()
	bad := QueryRiskPositionsPageOrderOf(QueryRiskPositionsPageOrderByNotionalCents.Asc(), QueryRiskPositionsPageOrderByNotionalCents.Desc())
	var dst []any
	sub := TotalExchangeEquityCentsQuery()
	err := expandQueryRiskPositionsPageParams(&dst, rt.DialectQuestion, paramsQueryRiskPositionsPage{MatchingPositions: sub, Order: bad})
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Fatalf("err = %v, want runtime.ErrInvalidArgument", err)
	}
}
