package runtime_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/d"
	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

func itemName(t *testing.T, db *sql.DB, id int64) string {
	t.Helper()
	var s string
	if err := db.QueryRow("SELECT name FROM items WHERE id = ?", id).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

// Pipeline and PipelineTx of a DB run the operations of several packages, with values forwarded between them,
// as one atomic batch.
func TestDBPipelines(t *testing.T) {
	t.Parallel()
	stop := errors.New("stop")
	entry := map[string]func(db *runtime.DB, ctx context.Context, fn func(*runtime.Pipeline) error) error{
		"Pipeline": (*runtime.DB).Pipeline,
		"PipelineTx": func(db *runtime.DB, ctx context.Context, fn func(*runtime.Pipeline) error) error {
			return db.PipelineTx(ctx, fn, runtime.WithTxRetry(runtime.DefaultRetryPolicy()))
		},
	}
	for name, run := range entry {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sqlDB := openItems(t)
			db := runtime.Open(sqlDB)
			var item *runtime.RowFuture[a.Item]
			if err := run(db, ctx, func(p *runtime.Pipeline) error {
				count := b.WrapPipeline(p).CountGrp(1).AssertFound() // 2
				a.WrapPipeline(p).SetGrp(count.Arg(), 1).AssertRows(1)
				item = a.WrapPipeline(p).GetItem(1)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if it, err := item.Get(); err != nil || it.Name != "x" {
				t.Fatalf("item = %+v, %v", it, err)
			}
			var grp int
			if err := sqlDB.QueryRow("SELECT grp FROM items WHERE id = 1").Scan(&grp); err != nil || grp != 2 {
				t.Fatalf("grp = %d, %v", grp, err)
			}

			for what, build := range map[string]func(p *runtime.Pipeline) error{
				"abort": func(p *runtime.Pipeline) error {
					a.WrapPipeline(p).Touch("gone", 1)
					p.Abort(stop)
					return nil
				},
				"callback error": func(p *runtime.Pipeline) error { a.WrapPipeline(p).Touch("gone", 1); return stop },
			} {
				if err := run(db, ctx, build); !errors.Is(err, stop) {
					t.Errorf("%s: %v", what, err)
				}
				if got := itemName(t, sqlDB, 1); got != "x" {
					t.Errorf("%s committed: name = %q", what, got)
				}
			}
			// a pipeline runs on one engine
			err := run(db, ctx, func(p *runtime.Pipeline) error {
				a.WrapPipeline(p).Touch("n", 1)
				d.WrapPipeline(p).Touch("n", 1)
				return nil
			})
			if !errors.Is(err, runtime.ErrInvalidArgument) || itemName(t, sqlDB, 1) != "x" {
				t.Errorf("two engines: %v", err)
			}
			if err := run(db, ctx, nil); !errors.Is(err, runtime.ErrNilArgument) {
				t.Errorf("nil callback: %v", err)
			}
			st := db.CacheStats()
			if st.SequentialPipelines == 0 || st.WirePipelines != 0 {
				t.Errorf("stats = %+v", st)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if err := sqlDB.Ping(); err != nil {
				t.Fatalf("Close closed the *sql.DB: %v", err)
			}
		})
	}
}

// InTx runs batches of several packages and generated methods (through WithTx of SQL()) in one transaction,
// which commits or rolls back as a whole.
func TestDBInTx(t *testing.T) {
	t.Parallel()
	stop := errors.New("stop")
	for _, outcome := range []error{nil, stop} {
		t.Run(fmt.Sprint(outcome), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sqlDB := openItems(t)
			db := runtime.Open(sqlDB, runtime.WithPrepared(false), runtime.WithWire(runtime.WireOff))
			defer db.Close()
			q := a.New(sqlDB)
			defer q.Close()
			var kept *runtime.Tx
			err := db.InTx(ctx, func(tx *runtime.Tx) error {
				kept = tx
				var n *runtime.RowFuture[int64]
				if err := tx.Run(ctx, func(p *runtime.Pipeline) {
					a.WrapPipeline(p).Touch("run", 1).AssertRows(1)
					n = b.WrapPipeline(p).CountGrp(1)
				}); err != nil {
					return err
				}
				count, err := n.Get()
				if err != nil || count != 2 {
					return fmt.Errorf("count = %d, %v", count, err)
				}
				if _, err := q.WithTx(tx.SQL()).Touch(ctx, "view", 2); err != nil {
					return err
				}
				return outcome
			})
			if !errors.Is(err, outcome) {
				t.Fatalf("InTx = %v, want %v", err, outcome)
			}
			want := []string{"run", "view"}
			if outcome != nil {
				want = []string{"x", "y"}
			}
			if got := []string{itemName(t, sqlDB, 1), itemName(t, sqlDB, 2)}; got[0] != want[0] || got[1] != want[1] {
				t.Errorf("names = %v, want %v", got, want)
			}
			if err := kept.Run(ctx, func(*runtime.Pipeline) {}); !errors.Is(err, sql.ErrTxDone) {
				t.Errorf("Run after InTx: %v", err)
			}
			if st := db.CacheStats(); st.PreparedHits != 0 || st.ActivePrepared != 0 || st.SequentialPipelines != 1 || st.FallbackReasons[runtime.FallbackWireOff] != 1 {
				t.Errorf("WithPrepared(false), WireOff: %+v", st)
			}
		})
	}
	db := runtime.Open(openItems(t))
	defer db.Close()
	if err := db.InTx(context.Background(), nil); !errors.Is(err, runtime.ErrNilArgument) {
		t.Errorf("nil callback: %v", err)
	}
	err := db.InTx(context.Background(), func(*runtime.Tx) error { return nil }, runtime.ReadOnly(), runtime.ReadOnly())
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("ReadOnly twice: %v", err)
	}
	if err := db.InTx(context.Background(), func(*runtime.Tx) error { return nil }, runtime.ReadOnly(), runtime.Isolation(sql.LevelDefault)); err != nil {
		t.Errorf("ReadOnly, Isolation: %v", err)
	}
}

// A nested transaction of a Tx keeps its work when its callback returns nil and undoes it, and only it, when
// the callback returns an error.
func TestTxInTx(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sqlDB := openItems(t)
	db := runtime.Open(sqlDB)
	defer db.Close()
	touch := func(name string, id int64) func(tx *runtime.Tx) error {
		return func(tx *runtime.Tx) error {
			return tx.Run(ctx, func(p *runtime.Pipeline) { a.WrapPipeline(p).Touch(name, id).AssertRows(1) })
		}
	}
	stop := errors.New("stop")
	err := db.InTx(ctx, func(tx *runtime.Tx) error {
		if err := tx.InTx(ctx, touch("kept", 1)); err != nil {
			return err
		}
		if err := tx.InTx(ctx, func(inner *runtime.Tx) error {
			if err := touch("undone", 2)(inner); err != nil {
				return err
			}
			return stop
		}); err != stop {
			return fmt.Errorf("the nested transaction: %w", err)
		}
		if err := tx.InTx(ctx, nil); !errors.Is(err, runtime.ErrNilArgument) {
			return fmt.Errorf("nil callback: %w", err)
		}
		return nil
	})
	if got := []string{itemName(t, sqlDB, 1), itemName(t, sqlDB, 2)}; err != nil || got[0] != "kept" || got[1] != "y" {
		t.Errorf("InTx: %v, names %v", err, got)
	}
}

// A Run that fails counts even when it had nothing to run: a nil callback makes the transaction of InTx
// rollback-only, so a batch the caller meant to send is not silently left out of a commit. A joined Tx leaves
// the decision to the caller.
func TestNilRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sqlDB := openItems(t)
	db := runtime.Open(sqlDB)
	defer db.Close()
	nilRun := func(tx *runtime.Tx) {
		if err := tx.Run(ctx, nil); !errors.Is(err, runtime.ErrNilArgument) {
			t.Errorf("nil callback: %v", err)
		}
	}
	touch := func(tx *runtime.Tx) error {
		return tx.Run(ctx, func(p *runtime.Pipeline) { a.WrapPipeline(p).Touch("run", 1) })
	}
	err := db.InTx(ctx, func(tx *runtime.Tx) error {
		if err := touch(tx); err != nil {
			return err
		}
		nilRun(tx)
		return nil
	})
	if !errors.Is(err, runtime.ErrTxRollbackOnly) || !errors.Is(err, runtime.ErrNilArgument) || itemName(t, sqlDB, 1) != "x" {
		t.Errorf("InTx after a nil Run: %v, name %q", err, itemName(t, sqlDB, 1))
	}
	own, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = own.Rollback() }()
	joined := db.Join(own)
	defer joined.Close()
	nilRun(joined)
	if err := touch(joined); err != nil {
		t.Fatal(err)
	}
	if err := own.Commit(); err != nil || itemName(t, sqlDB, 1) != "run" {
		t.Errorf("joined: %v, name %q", err, itemName(t, sqlDB, 1))
	}
}

// Join runs sqlgen's batches in a transaction the caller began and ends.
func TestDBJoin(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("commit %v", commit), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sqlDB := openItems(t)
			db := runtime.Open(sqlDB)
			defer db.Close()
			sqlTx, err := sqlDB.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sqlTx.Rollback() }()
			tx := db.Join(sqlTx)
			if tx.SQL() != sqlTx {
				t.Fatal("SQL() is not the joined transaction")
			}
			// a batch that fails leaves the decision to the caller
			if err := tx.Run(ctx, func(p *runtime.Pipeline) { a.WrapPipeline(p).Touch("no row", 99).AssertRows(1) }); !errors.Is(err, runtime.ErrAssertionFailed) {
				t.Fatalf("failed batch: %v", err)
			}
			if err := tx.Run(ctx, func(p *runtime.Pipeline) { a.WrapPipeline(p).Touch("joined", 1) }); err != nil {
				t.Fatal(err)
			}
			if err := tx.Close(); err != nil {
				t.Fatal(err)
			}
			if err := tx.Run(ctx, func(*runtime.Pipeline) {}); !errors.Is(err, sql.ErrTxDone) {
				t.Fatalf("Run after Close: %v", err)
			}
			end, want := sqlTx.Rollback, "x"
			if commit {
				end, want = sqlTx.Commit, "joined"
			}
			if err := end(); err != nil {
				t.Fatal(err)
			}
			if got := itemName(t, sqlDB, 1); got != want {
				t.Fatalf("name = %q, want %q", got, want)
			}
		})
	}
}

// A *DB runs statements outside a transaction, a *Tx inside its own: what generated code reads from a Handle.
func TestHandleTargets(t *testing.T) {
	t.Parallel()
	sqlDB := openItems(t)
	db := runtime.Open(sqlDB)
	defer db.Close()
	var h runtime.Handle = db
	outside := rt.TargetOf(h)
	if outside.DB != sqlDB || outside.TxCache != nil || outside.Cache == nil {
		t.Fatalf("target of the DB: %+v", outside)
	}
	if err := db.InTx(context.Background(), func(tx *runtime.Tx) error {
		h = tx
		if in := rt.TargetOf(h); in.DB != sqlDB || in.Cache != outside.Cache || in.TxCache == nil || in.TxCache.Tx() != tx.SQL() {
			t.Errorf("target of the Tx: %+v", in)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
