package pgxwire

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/genrt"
)

// byteCounter is a network connection that counts the bytes it writes.
type byteCounter struct {
	net.Conn
	n *atomic.Int64
}

func (c byteCounter) Write(p []byte) (int, error) {
	c.n.Add(int64(len(p)))
	return c.Conn.Write(p)
}

// BenchmarkBatch measures what the driver itself costs to send a batch of simple writes and read its answers
// (allocs/op is the number to watch; ns/op includes the loopback round trip to the first engine configured):
// a transaction of its own, one the caller began, and the latter with every statement guarded by a savepoint.
// The hot/ variants send the statements prepared (genrt.PipelineOp.Prepare), as the runtime does once they are
// hot, and plan/ a read whose planning costs more than its execution. B/batch is what the client writes.
func BenchmarkBatch(b *testing.B) {
	cfg, err := pgx.ParseConfig(firstDSN(b))
	if err != nil {
		b.Fatal(err)
	}
	var written atomic.Int64
	dial := cfg.DialFunc
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		return byteCounter{c, &written}, err
	}
	dc, err := (&connector{base: stdlib.GetConnector(*cfg), names: &typeNames{}}).Connect(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer dc.Close()
	c := dc.(*conn)
	ctx := context.Background()
	exec := func(sql string) {
		if _, err := c.Conn.Conn().Exec(ctx, sql); err != nil {
			b.Fatalf("%s: %v", sql, err)
		}
	}
	exec("CREATE TEMP TABLE sqlgen_bench (id int PRIMARY KEY, v int)")
	exec("INSERT INTO sqlgen_bench SELECT i, 0 FROM generate_series(1, 16) i")
	ops := func(n int, guarded bool, prepare int) []genrt.PipelineOp {
		ops := make([]genrt.PipelineOp, n)
		for i := range ops {
			ops[i] = hot(write("UPDATE sqlgen_bench SET v = v + $1 WHERE id = $2", int64(1), int64(i%16+1)), prepare)
			if guarded {
				ops[i].SQL = "WITH u AS (UPDATE sqlgen_bench SET v = v + $1 WHERE id = $2 RETURNING 1) " +
					"SELECT count(*) FROM u"
				ops[i].Decorators.AssertRows = 1
			}
		}
		return ops
	}
	run := func(b *testing.B, batch []genrt.PipelineOp, send func([]genrt.PipelineOp) error) {
		b.ReportAllocs()
		start := written.Load()
		for b.Loop() {
			if err := send(batch); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(written.Load()-start)/float64(b.N), "B/batch")
	}
	ownTx := func(batch []genrt.PipelineOp) error { return c.ExecTxPipeline(ctx, nil, batch) }
	for _, prepare := range []int{0, 256} {
		prefix := ""
		if prepare > 0 {
			prefix = "hot/"
		}
		for _, n := range []int{3, 10} {
			b.Run(fmt.Sprintf("%sown-tx/ops=%d", prefix, n), func(b *testing.B) {
				run(b, ops(n, false, prepare), ownTx)
			})
			for _, guarded := range []bool{false, true} {
				b.Run(fmt.Sprintf("%scallers-tx/guarded=%v/ops=%d", prefix, guarded, n), func(b *testing.B) {
					exec("BEGIN")
					defer exec("ROLLBACK")
					callersTx := func(batch []genrt.PipelineOp) error { return c.ExecPipeline(ctx, batch) }
					run(b, ops(n, guarded, prepare), callersTx)
				})
			}
		}
		// a three-way join of the catalog by key: planning it costs more than running it
		const plan = "SELECT c.relname, n.nspname, count(a.attnum) FROM pg_class c " +
			"JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid " +
			"WHERE c.relname = $1 GROUP BY c.relname, n.nspname"
		b.Run(prefix+"plan/own-tx/ops=3", func(b *testing.B) {
			batch := make([]genrt.PipelineOp, 3)
			for i := range batch {
				batch[i] = hot(write(plan, "pg_class"), prepare)
			}
			run(b, batch, ownTx)
		})
	}
}
