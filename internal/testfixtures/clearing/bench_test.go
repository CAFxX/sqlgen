package clearing

import (
	"context"
	"testing"
)

// BenchmarkAddCond measures queueing one read and one condition on it (nothing is flushed): the cost the
// condition adds to building a pipeline.
func BenchmarkAddCond(b *testing.B) {
	q, _ := openRiskDB(b, 0)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		p := q.Pipeline(ctx)
		fut := p.GetAccountCollateralCents(1, 2)
		_ = GetAccountCollateralCentsWhere(fut).Covers(100)
	}
}

// BenchmarkQueueReadOnly is the same without the condition.
func BenchmarkQueueReadOnly(b *testing.B) {
	q, _ := openRiskDB(b, 0)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		p := q.Pipeline(ctx)
		_ = p.GetAccountCollateralCents(1, 2)
	}
}

// BenchmarkKeysetPage is the second page of a keyset-paginated query, cursor construction included.
func BenchmarkKeysetPage(b *testing.B) {
	q, _ := openRiskDB(b, 200)
	ctx := context.Background()
	sub := matchingPositions([]int64{1, 2}, []string{"crypto", "equity", "rates"})
	order := QueryRiskPositionsPageOrder{}
	first, err := q.QueryRiskPositionsPage(ctx, sub, QueryRiskPositionsPageSeek{}, order, 10)
	if err != nil || len(first) != 10 {
		b.Fatal(err, len(first))
	}
	last := first[len(first)-1]
	b.ReportAllocs()
	for b.Loop() {
		rows, err := q.QueryRiskPositionsPage(ctx, sub, QueryRiskPositionsPageSeekAfter(last, order), order, 10)
		if err != nil || len(rows) != 10 {
			b.Fatal(err, len(rows))
		}
	}
}

// BenchmarkPageWithCursor is the same page with the cursor built once.
func BenchmarkPageWithCursor(b *testing.B) {
	q, rows := openRiskDB(b, 200)
	ctx := context.Background()
	sub := matchingPositions([]int64{1, 2}, []string{"crypto", "equity", "rates"})
	order := QueryRiskPositionsPageOrder{}
	cursor := QueryRiskPositionsPageSeekAfter(rows[0], order)
	b.ReportAllocs()
	for b.Loop() {
		page, err := q.QueryRiskPositionsPage(ctx, sub, cursor, order, 10)
		if err != nil || len(page) != 10 {
			b.Fatal(err, len(page))
		}
	}
}

var sinkSeek QueryRiskPositionsPageSeek

func BenchmarkCursorOnly(b *testing.B) {
	last := RiskPositionView{PositionID: 10, NotionalCents: 3, UpdatedSeq: 7}
	b.ReportAllocs()
	for b.Loop() {
		sinkSeek = QueryRiskPositionsPageSeekAfter(last, QueryRiskPositionsPageOrder{})
	}
}

// BenchmarkSelectCols is a projected query of many rows.
func BenchmarkSelectCols(b *testing.B) {
	q, _ := openRiskDB(b, 200)
	ctx := context.Background()
	sub := matchingPositions([]int64{1, 2}, []string{"crypto", "equity", "rates"})
	b.ReportAllocs()
	for b.Loop() {
		rows, err := q.QueryRiskPositionsPage(ctx, sub, QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{},
			200, QueryRiskPositionsPageColPositionID|QueryRiskPositionsPageColSymbol)
		if err != nil || len(rows) != 150 { // account 3, a quarter of them, is frozen
			b.Fatal(err, len(rows))
		}
	}
}
