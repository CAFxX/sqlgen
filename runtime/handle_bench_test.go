package runtime_test

import (
	"context"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
)

// Each entry point of a runtime.DB next to the one of a generated Queries it stands beside, on SQLite: the
// same statements, so the allocations differ by what the entry point itself costs.
func BenchmarkHandles(b *testing.B) {
	ctx := context.Background()
	sqlDB := openItems(b)
	q := a.New(sqlDB)
	defer q.Close()
	db := runtime.Open(sqlDB)
	defer db.Close()
	touch := func(p *runtime.Pipeline) { a.WrapPipeline(p).Touch("n", 1) }
	run := func(name string, op func() error) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := op(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	run("Pipeline/generated", func() error {
		p := q.Pipeline(ctx)
		touch(p.Runtime())
		return p.Flush()
	})
	run("Pipeline/handle", func() error {
		return db.Pipeline(ctx, func(p *runtime.Pipeline) error { touch(p); return nil })
	})
	run("PipelineTx/generated", func() error {
		return q.PipelineTx(ctx, nil, func(p *a.Pipeline) error { touch(p.Runtime()); return nil })
	})
	run("PipelineTx/handle", func() error {
		return db.PipelineTx(ctx, func(p *runtime.Pipeline) error { touch(p); return nil })
	})
	// the same statement in a Try block that is kept, and in one that is rolled back
	for name, abort := range map[string]bool{"kept": false, "rolled back": true} {
		run("PipelineTx try "+name+"/generated", func() error {
			return q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
				p.Try(func(p *a.Pipeline) {
					touch(p.Runtime())
					if abort {
						p.Abort(nil)
					}
				})
				return nil
			})
		})
	}
	run("InTx empty/generated", func() error { return q.InTx(ctx, nil, func(*a.Queries) error { return nil }) })
	run("InTx empty/handle", func() error { return db.InTx(ctx, func(*runtime.Tx) error { return nil }) })
	run("InTx one batch/generated", func() error {
		return q.InTx(ctx, nil, func(tq *a.Queries) error {
			p := tq.Pipeline(ctx)
			touch(p.Runtime())
			return p.Flush()
		})
	})
	run("InTx one batch/handle", func() error {
		return db.InTx(ctx, func(tx *runtime.Tx) error { return tx.Run(ctx, touch) })
	})
	// a nested transaction next to the flat one of the same statements
	run("InTx nested empty/generated", func() error {
		return q.InTx(ctx, nil, func(tq *a.Queries) error {
			return tq.InTx(ctx, nil, func(*a.Queries) error { return nil })
		})
	})
	run("InTx nested empty/handle", func() error {
		return db.InTx(ctx, func(tx *runtime.Tx) error {
			return tx.InTx(ctx, func(*runtime.Tx) error { return nil })
		})
	})
	run("InTx nested one batch/generated", func() error {
		return q.InTx(ctx, nil, func(tq *a.Queries) error {
			return tq.PipelineTx(ctx, nil, func(p *a.Pipeline) error { touch(p.Runtime()); return nil })
		})
	})
	run("InTx nested one batch/handle", func() error {
		return db.InTx(ctx, func(tx *runtime.Tx) error {
			return tx.InTx(ctx, func(inner *runtime.Tx) error { return inner.Run(ctx, touch) })
		})
	})
	sqlDB.SetMaxOpenConns(1)
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	run("Join one batch/generated", func() error {
		view := q.WithTx(tx)
		defer view.Close()
		p := view.Pipeline(ctx)
		touch(p.Runtime())
		return p.Flush()
	})
	run("Join one batch/handle", func() error {
		joined := db.Join(tx)
		defer joined.Close()
		return joined.Run(ctx, touch)
	})
}
