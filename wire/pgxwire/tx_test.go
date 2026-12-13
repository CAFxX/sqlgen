package pgxwire_test

// A transaction database/sql begins sends its BEGIN with its first statement (tx.go): what that costs, and that
// nothing of the transaction ever runs outside it, whatever sends first.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

var errCallback = errors.New("the callback's own failure")

// inTx runs fn in a transaction sqlgen manages (InTx) on db, under opts.
func inTx(ctx context.Context, db *sql.DB, opts []sqlgen.TxOption, fn func(tc *genrt.TxStmtCache) error) error {
	return genrt.RunTxWithRetry(ctx, db, nil, nil, nil, opts, fn)
}

// run flushes a pipeline of build in tc's transaction (a Run of InTx).
func (k *kv) run(ctx context.Context, db *sql.DB, tc *genrt.TxStmtCache, build func(p *genrt.Pipeline)) error {
	p := genrt.NewPipeline(ctx, db, k.cache, tc, true, genrt.EnginePostgres)
	build(p)
	return p.Flush()
}

// The network turns of a transaction per shape, counted as the writes on the connection: the BEGIN costs none of its
// own, and a transaction that sends nothing costs nothing, its COMMIT or ROLLBACK included.
func TestTransactionTurns(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		upd := func(p *genrt.Pipeline) { k.Upd(p, 1, 1) }
		shapes := []struct {
			name  string
			turns int64
			err   error
			call  func() error
		}{
			{"InTx running nothing", 0, nil, func() error {
				return inTx(ctx, db, nil, func(*genrt.TxStmtCache) error { return nil })
			}},
			{"InTx running nothing whose callback fails", 0, errCallback, func() error {
				return inTx(ctx, db, nil, func(*genrt.TxStmtCache) error { return errCallback })
			}},
			{"InTx{read}", 2, nil, func() error {
				return inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error {
					_, err := k.seqGet(ctx, db, tc, 1)
					return err
				})
			}},
			{"InTx{read} whose callback then fails", 2, errCallback, func() error {
				return inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error {
					if _, err := k.seqGet(ctx, db, tc, 1); err != nil {
						return err
					}
					return errCallback
				})
			}},
			{"InTx{write}", 2, nil, func() error {
				return inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error { return k.seqUpd(ctx, db, tc, 1, 2) })
			}},
			{"InTx{Run}", 2, nil, func() error {
				return inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error { return k.run(ctx, db, tc, upd) })
			}},
			{"InTx{read; Run}", 3, nil, func() error {
				return inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error {
					if _, err := k.seqGet(ctx, db, tc, 1); err != nil {
						return err
					}
					return k.run(ctx, db, tc, upd)
				})
			}},
			{"InTx{nested InTx{Run}}", 2, nil, func() error {
				return inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error {
					return genrt.RunTxWithRetry(ctx, db, k.cache, tc, nil, nil, func(nested *genrt.TxStmtCache) error {
						return k.run(ctx, db, nested, upd)
					})
				})
			}},
			{"InTx{read}, serializable and read-only", 2, nil, func() error {
				return inTx(ctx, db, []sqlgen.TxOption{sqlgen.Isolation(sql.LevelSerializable), sqlgen.ReadOnly()},
					func(tc *genrt.TxStmtCache) error { _, err := k.seqGet(ctx, db, tc, 1); return err })
			}},
			{"PipelineTx", 1, nil, func() error {
				return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { upd(p); return nil })
			}},
			{"BeginTx, Commit", 0, nil, func() error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				return tx.Commit()
			}},
			{"BeginTx, the application's statement, Commit", 3, nil, func() error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, "UPDATE "+k.table+" SET v = v + 1 WHERE id = 3"); err != nil {
					_ = tx.Rollback()
					return err
				}
				return tx.Commit()
			}},
		}
		for _, s := range shapes {
			var got [2]int64
			for i := range got { // first-seen and warm alike
				before := n.all.Load()
				if err := s.call(); !errors.Is(err, s.err) || (s.err == nil) != (err == nil) {
					t.Fatalf("%s: %v, want %v", s.name, err, s.err)
				}
				got[i] = n.all.Load() - before
			}
			if got != [2]int64{s.turns, s.turns} {
				t.Errorf("%s: %v turns, want %d", s.name, got, s.turns)
			}
		}
		poolIdle(t, db)
	})
}

// Whatever runs first in a transaction (a statement of sqlgen's in-band or a pipeline, which carry the BEGIN, or the
// application's SQL, a statement it prepared, which pgx runs behind a BEGIN of its own), it runs inside the
// transaction: rolling the transaction back undoes it. The transaction's isolation level and read-only mode apply on
// every path.
func TestTransactionNeverRunsOutsideIt(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		set := "UPDATE " + k.table + " SET v = v + 100 WHERE id = 1"
		firsts := map[string]func(tc *genrt.TxStmtCache) error{
			"a statement of sqlgen's": func(tc *genrt.TxStmtCache) error { return k.seqUpd(ctx, db, tc, 100, 1) },
			"a pipeline": func(tc *genrt.TxStmtCache) error {
				return k.run(ctx, db, tc, func(p *genrt.Pipeline) { k.Upd(p, 100, 1) })
			},
			"the application's statement with an argument": func(tc *genrt.TxStmtCache) error {
				_, err := tc.Tx().ExecContext(ctx, "UPDATE "+k.table+" SET v = v + $1 WHERE id = 1", 100)
				return err
			},
			"the application's statement in the simple protocol": func(tc *genrt.TxStmtCache) error {
				_, err := tc.Tx().ExecContext(ctx, set)
				return err
			},
			"the application's query": func(tc *genrt.TxStmtCache) error {
				var v int64
				return tc.Tx().QueryRowContext(ctx, set+" RETURNING v").Scan(&v)
			},
			"a statement the application prepared": func(tc *genrt.TxStmtCache) error {
				st, err := tc.Tx().PrepareContext(ctx, set)
				if err != nil {
					return err
				}
				defer st.Close()
				_, err = st.ExecContext(ctx)
				return err
			},
		}
		for name, first := range firsts {
			for _, opts := range [][]sqlgen.TxOption{nil, {sqlgen.Isolation(sql.LevelSerializable)}} {
				err := inTx(ctx, db, opts, func(tc *genrt.TxStmtCache) error {
					if err := first(tc); err != nil {
						return err
					}
					return errCallback
				})
				if !errors.Is(err, errCallback) {
					t.Fatalf("%s: %v", name, err)
				}
				sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}})
			}
		}

		mode := stmtDesc("Mode",
			"SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only')", "", 0)
		modeCache := genrt.NewStmtCache() // statement ids of its own: k's would collide
		t.Cleanup(func() { _ = modeCache.Close() })
		readOnly := []sqlgen.TxOption{sqlgen.Isolation(sql.LevelSerializable), sqlgen.ReadOnly()}
		reads := map[string]func(tc *genrt.TxStmtCache) (iso, ro any, err error){
			"a statement of sqlgen's": func(tc *genrt.TxStmtCache) (any, any, error) {
				rows, err := seqRows(ctx, db, tc, modeCache, mode)
				if err != nil || len(rows) != 1 {
					return nil, nil, errors.Join(err, errors.New("not one row"))
				}
				return rows[0][0], rows[0][1], nil
			},
			"the application's query": func(tc *genrt.TxStmtCache) (iso, ro any, err error) {
				var i, r string
				err = tc.Tx().QueryRowContext(ctx, mode.Segments[0]).Scan(&i, &r)
				return i, r, err
			},
		}
		for name, read := range reads {
			var iso, ro any
			err := inTx(ctx, db, readOnly, func(tc *genrt.TxStmtCache) (err error) {
				iso, ro, err = read(tc)
				return err
			})
			if err != nil || iso != "serializable" || ro != "on" {
				t.Fatalf("%s: isolation %v, read-only %v, %v", name, iso, ro, err)
			}
		}
		err := inTx(ctx, db, readOnly, func(tc *genrt.TxStmtCache) error {
			return k.run(ctx, db, tc, func(p *genrt.Pipeline) { k.Upd(p, 100, 1) })
		})
		if code := pgCode(err); code != "25006" { // read_only_sql_transaction
			t.Fatalf("a write in a read-only transaction: %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}})
		poolIdle(t, db)
	})
}

// A context that ends between BeginTx and the first statement sends nothing: the statement fails with the context's
// error before anything is sent, and the connection, outside any transaction, serves the next one.
func TestContextEndsBeforeTheFirstStatement(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		before := n.all.Load()
		short, cancel := context.WithCancel(ctx)
		err := inTx(short, db, nil, func(tc *genrt.TxStmtCache) error {
			cancel()
			return k.seqUpd(short, db, tc, 100, 1)
		})
		if !errors.Is(err, context.Canceled) || n.all.Load() != before {
			t.Fatalf("%v, %d turns", err, n.all.Load()-before)
		}
		// a statement's own context, ended, leaves the transaction usable, its BEGIN still to be sent
		err = inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error {
			ended, cancel := context.WithCancel(ctx)
			cancel()
			if err := k.seqUpd(ended, db, tc, 100, 1); !errors.Is(err, context.Canceled) {
				return errors.Join(errors.New("a statement under an ended context"), err)
			}
			return k.seqUpd(ctx, db, tc, 1, 1)
		})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 20}, {3, 30}})
		poolIdle(t, db)
	})
}

// A connection that dies between BeginTx and the first statement fails that statement (database/sql can no longer
// take another connection for it, as it did for a BEGIN sent at BeginTx): InTx returns the failure, nothing is
// committed, the pool discards the connection, and WithTxRetry runs the callback again on another one.
func TestConnectionLostBeforeTheFirstStatement(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		if e.crdb {
			t.Skip("pg_terminate_backend: PostgreSQL and YugabyteDB")
		}
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		for _, retry := range []bool{false, true} {
			var pid int64
			if err := db.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
				t.Fatal(err)
			}
			var opts []sqlgen.TxOption
			if retry {
				policy := sqlgen.TxRetryPolicy{MaxRetries: 1, BaseDelay: 1, MaxDelay: 1}
				opts = []sqlgen.TxOption{sqlgen.WithTxRetry(policy)}
			}
			attempts := 0
			err := inTx(ctx, db, opts, func(tc *genrt.TxStmtCache) error {
				attempts++
				if attempts == 1 {
					if _, err := plain.ExecContext(ctx, "SELECT pg_terminate_backend($1)", pid); err != nil {
						t.Skipf("terminating a backend: %v", err)
					}
					for gone := false; !gone; { // until the server let go of it: the next write meets a closed session
						var n int
						row := plain.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", pid)
						if err := row.Scan(&n); err != nil {
							return err
						}
						gone = n == 0
					}
				}
				return k.seqUpd(ctx, db, tc, 100, 1)
			})
			lost := errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, driver.ErrBadConn)
			switch {
			case retry && (err != nil || attempts != 2):
				t.Fatalf("under WithTxRetry: %d attempts, %v", attempts, err)
			case !retry && (!lost || attempts != 1):
				t.Fatalf("%d attempts, %v: want the connection's loss", attempts, err)
			}
			want := []row{{1, 10}, {2, 20}, {3, 30}}
			if retry {
				want[0].V = 110
			}
			sameRows(t, k.rows(t, plain), want)
			poolIdle(t, db)
		}
	})
}

// A hot statement the server dropped (DEALLOCATE ALL), run first in a transaction: the BEGIN that rode with it began
// the transaction, which the statement's failure aborted, as with a BEGIN sent on its own: the error is the caller's,
// the transaction is rolled back, and the next call prepares the statement again.
func TestStaleStatementFirstInATransaction(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		if heldOn(e, 1) == 0 {
			t.Skip("nothing is prepared here")
		}
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		for range 2 {
			if err := k.seqUpd(ctx, db, nil, 1, 1); err != nil {
				t.Fatal(err)
			}
		}
		if held := checkPrepared(t, ctx, db, 256); len(held) != 1 {
			t.Fatalf("the update is not prepared: %v", held)
		}
		execSimple(t, ctx, db, "DEALLOCATE ALL")
		err := inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error { return k.seqUpd(ctx, db, tc, 100, 1) })
		if pgCode(err) != "26000" {
			t.Fatalf("a stale statement first in a transaction: %v", err)
		}
		upd := func(tc *genrt.TxStmtCache) error { return k.seqUpd(ctx, db, tc, 1, 1) }
		if err := inTx(ctx, db, nil, upd); err != nil {
			t.Fatal(err)
		}
		checkPrepared(t, ctx, db, 256)
		sameRows(t, k.rows(t, plain), []row{{1, 13}, {2, 20}, {3, 30}})
		poolIdle(t, db)
	})
}

// A transaction that sends nothing costs nothing on a scripted backend either: no BEGIN, no COMMIT or ROLLBACK, and
// options pgx refuses are refused before anything is sent.
func TestEmptyTransactionSendsNothing(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{fault: commitFault{answered: true, severity: healthy}}
	db, _ := backend.pool(t, true)
	ctx := ctxT(t)
	for _, end := range []func(*sql.Tx) error{(*sql.Tx).Commit, (*sql.Tx).Rollback} {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := end(tx); err != nil {
			t.Fatal(err)
		}
	}
	if err := inTx(ctx, db, nil, func(*genrt.TxStmtCache) error { return errCallback }); !errors.Is(err, errCallback) {
		t.Fatal(err)
	}
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}); err == nil {
		t.Fatal("an isolation level PostgreSQL does not have was accepted")
	}
	if q, s := backend.queries.Load(), backend.syncs.Load(); q != 0 || s != 0 {
		t.Fatalf("%d queries, %d Syncs sent", q, s)
	}
}

// A BEGIN that rode with the first batch and failed leaves the transaction without one on the server: every later
// statement of it fails with that failure before anything is sent (none runs outside a transaction), its COMMIT
// commits nothing and says so (pgx.ErrTxCommitRollback), its ROLLBACK sends nothing, and the connection serves the
// next caller. A transient failure of the BEGIN is retried under WithTxRetry, like the BEGIN of BeginTx was.
func TestBeginThatRodeFails(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{true, false} {
		backend := failingBegin("23505")
		db, cache := backend.pool(t, true)
		ctx := ctxT(t)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		flush := func() error {
			p := genrt.NewPipeline(ctx, db, cache, genrt.NewTxStmtCache(tx), false, genrt.EnginePostgres)
			queueInsert(p)
			return p.Flush()
		}
		if err := flush(); pgCode(err) != "23505" {
			t.Fatalf("the first batch: %v", err)
		}
		if err := flush(); pgCode(err) != "23505" {
			t.Fatalf("the second batch: %v", err)
		}
		if _, err := tx.ExecContext(ctx, insertOne.StaticSQL); pgCode(err) != "23505" {
			t.Fatalf("the application's statement: %v", err)
		}
		if err := tx.QueryRowContext(ctx, "SELECT 1").Scan(new(int)); pgCode(err) != "23505" {
			t.Fatalf("the application's query: %v", err)
		}
		if commit {
			if err := tx.Commit(); !errors.Is(err, pgx.ErrTxCommitRollback) {
				t.Fatalf("Commit: %v", err)
			}
		} else if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
		if q, s := backend.queries.Load(), backend.syncs.Load(); q != 0 || s != 1 || backend.commits.Load() != 0 {
			t.Fatalf("%d queries, %d Syncs, %d commits", q, s, backend.commits.Load())
		}
		if _, err := db.ExecContext(ctx, insertOne.StaticSQL); err != nil { // the simple protocol: no BEGIN to fail
			t.Fatal(err)
		}
	}

	backend := failingBegin("40001")
	db, cache := backend.pool(t, true)
	attempts := 0
	err := runInTx(ctxT(t), db, cache, &attempts)
	if pgCode(err) != "40001" || attempts != 3 {
		t.Fatalf("%d attempts, %v", attempts, err)
	}
	if q, s, r := backend.queries.Load(), backend.syncs.Load(), backend.rollbacks.Load(); q != 0 || s != 3 || r != 0 {
		t.Fatalf("%d queries, %d Syncs, %d ROLLBACKs", q, s, r)
	}

	// A statement of sqlgen's run on its own carries the BEGIN too (in-band: pgx's default mode).
	backend = failingBegin("23505")
	cfg := backend.start(t)
	cfg.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	db = sql.OpenDB(pgxwire.Connector(cfg))
	t.Cleanup(func() { _ = db.Close() })
	insertArg := &genrt.QueryDescriptor{Name: "InsArg", StmtID: 5, StmtVerb: genrt.VerbInsert,
		StaticSQL: "INSERT INTO t VALUES ($1)", Segments: []string{"INSERT INTO t VALUES (", ")"},
		Slots: []genrt.Slot{{Kind: genrt.SlotScalar}}}
	ctx := ctxT(t)
	insert := func(tc *genrt.TxStmtCache) error {
		in := genrt.RenderInput{}
		_, err := cache.Exec(ctx, db, tc, true, genrt.MakeVariantKey(5, 0, 0, 0), 5, genrt.ComputeBatchShapeTag(0, 0),
			0, nil, genrt.DialectDollar, insertArg, &in, int64(1))
		return err
	}
	err = inTx(ctx, db, nil, func(tc *genrt.TxStmtCache) error {
		if err := insert(tc); pgCode(err) != "23505" {
			return errors.Join(errors.New("the first statement"), err)
		}
		return insert(tc)
	})
	if pgCode(err) != "23505" {
		t.Fatal(err)
	}
	if q, s := backend.queries.Load(), backend.syncs.Load(); q != 0 || s != 1 {
		t.Fatalf("%d queries, %d Syncs", q, s)
	}
}

// failingBegin is a backend that answers BEGIN with an error of code and everything else as a healthy server.
func failingBegin(code string) *fakeBackend {
	return &fakeBackend{fault: commitFault{answered: true, severity: healthy}, failing: "BEGIN", failingCode: code}
}
