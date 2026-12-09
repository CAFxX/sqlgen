package pgxwire

import (
	"context"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen/genrt"
)

// BenchmarkBatch measures what the driver itself costs to send a batch of simple writes and read its answers
// (allocs/op is the number to watch; ns/op includes the loopback round trip to the first engine configured):
// a transaction of its own, one the caller began, and the latter with every statement guarded by a savepoint.
func BenchmarkBatch(b *testing.B) {
	c, closeConn := rawConn(b)
	defer closeConn()
	ctx := context.Background()
	exec := func(sql string) {
		if _, err := c.Conn.Conn().Exec(ctx, sql); err != nil {
			b.Fatalf("%s: %v", sql, err)
		}
	}
	exec("CREATE TEMP TABLE sqlgen_bench (id int PRIMARY KEY, v int)")
	exec("INSERT INTO sqlgen_bench SELECT i, 0 FROM generate_series(1, 16) i")
	ops := func(n int, guarded bool) []genrt.PipelineOp {
		ops := make([]genrt.PipelineOp, n)
		for i := range ops {
			ops[i] = write("UPDATE sqlgen_bench SET v = v + $1 WHERE id = $2", int64(1), int64(i%16+1))
			if guarded {
				ops[i].SQL = "WITH u AS (UPDATE sqlgen_bench SET v = v + $1 WHERE id = $2 RETURNING 1) " +
					"SELECT count(*) FROM u"
				ops[i].Decorators.AssertRows = 1
			}
		}
		return ops
	}
	for _, n := range []int{3, 10} {
		b.Run(fmt.Sprintf("own-tx/ops=%d", n), func(b *testing.B) {
			batch := ops(n, false)
			b.ReportAllocs()
			for b.Loop() {
				if err := c.ExecTxPipeline(ctx, nil, batch); err != nil {
					b.Fatal(err)
				}
			}
		})
		for _, guarded := range []bool{false, true} {
			b.Run(fmt.Sprintf("callers-tx/guarded=%v/ops=%d", guarded, n), func(b *testing.B) {
				batch := ops(n, guarded)
				exec("BEGIN")
				defer exec("ROLLBACK")
				b.ReportAllocs()
				for b.Loop() {
					if err := c.ExecPipeline(ctx, batch); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
