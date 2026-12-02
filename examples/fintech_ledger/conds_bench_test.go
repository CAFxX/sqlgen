package fintech_ledger

import (
	"context"
	"database/sql"
	"testing"
)

func benchQueries(b *testing.B) *Queries {
	b.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	q := New(db)
	b.Cleanup(func() { _ = q.Close() })
	return q
}

// BenchmarkAddCond measures queueing one read and one condition on it (nothing is flushed): the cost the
// condition adds to building a pipeline.
func BenchmarkAddCond(b *testing.B) {
	q := benchQueries(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		p := q.Pipeline(ctx)
		fut := p.GetAccount(1, 2)
		_ = GetAccountWhere(fut).Covers(100)
	}
}

// BenchmarkQueueReadOnly is the same without the condition.
func BenchmarkQueueReadOnly(b *testing.B) {
	q := benchQueries(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		p := q.Pipeline(ctx)
		_ = p.GetAccount(1, 2)
	}
}
