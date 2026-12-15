package integration

import (
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

func backendPID(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var pid int64
	if err := db.QueryRow("SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return pid
}

// Every way a single-round-trip transaction can fail must roll back, leave the very same connection
// usable (no discarded connection, no transaction left open) and not leak anything from the pool.
func TestRealEngineWireFailurePathsLeaveTheConnectionClean(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		wdb, turns := countingDB(t, e.dsn, true)
		q := pgq.New(wdb)
		defer q.Close()
		measure(t, wdb, turns, func() {}) // every connection measure uses is up: no failure may change their number
		pid := backendPID(t, wdb)
		opened := wdb.Stats().OpenConnections

		stop := errors.New("stop")
		// A transaction of the batch's own ends in the batch's round trip, its failure included: the COMMIT behind a
		// Sync of its own rolls the aborted transaction back. CockroachDB keeps a single Sync (it can then run the
		// batch again by itself) and pays a ROLLBACK when a statement fails.
		own := int64(1)
		if e.family == famCockroach {
			own = 2
		}
		failures := []struct {
			name  string
			run   func() error
			check func(error) bool
			turns int64
		}{
			{"failed assertion", func() error {
				return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					p.AddScoreOne(1, 1).AssertRows(1)
					p.AddScoreOne(1, 999).AssertRows(1)
					return nil
				})
			}, func(err error) bool { return errors.Is(err, sqlgen.ErrAssertionFailed) }, own},
			{"Abort in a taken branch", func() error {
				return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					p.AddScoreOne(1, 1)
					g := p.GetItem(1)
					p.If(g.Found(), func(p *pgq.Pipeline) { p.Abort(stop) })
					return nil
				})
			}, func(err error) bool { return errors.Is(err, stop) }, own},
			{"server error in the middle of the batch", func() error {
				return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					p.AddScoreOne(1, 1)
					p.InsertItem(1, 1, "dup", 0, "x")
					p.AddScoreOne(1, 2)
					return nil
				})
			}, duplicateKey, own},
			{"error in a standalone Flush", func() error {
				p := q.Pipeline(ctx)
				p.AddScoreOne(1, 1)
				p.InsertItem(1, 1, "dup", 0, "x")
				return p.Flush()
			}, duplicateKey, own},
			{"failed assertion behind a Try block", func() error {
				// a batch with Try blocks has Syncs of its own: the COMMIT is behind one on every engine
				return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					p.Try(func(p *pgq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) })
					p.AddScoreOne(1, 999).AssertRows(1)
					return nil
				})
			}, func(err error) bool { return errors.Is(err, sqlgen.ErrAssertionFailed) }, 1},
			{"error in a user-managed transaction", func() error {
				tx, err := wdb.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer tx.Rollback()
				p := q.WithTx(tx).Pipeline(ctx)
				p.AddScoreOne(1, 1)
				p.InsertItem(1, 1, "dup", 0, "x")
				return p.Flush()
			}, duplicateKey, 2}, // the batch, which carries the caller's BEGIN, and the ROLLBACK
		}
		for _, f := range failures {
			var err error
			cost := measure(t, wdb, turns, func() { err = f.run() })
			if err == nil || !f.check(err) {
				t.Fatalf("%s: err = %v", f.name, err)
			}
			t.Logf("%s: %s failed after %d turn(s)", e.name, f.name, cost)
			if cost != f.turns {
				t.Fatalf("%s: the failure cost %d turns, want %d", f.name, cost, f.turns)
			}
			if st := wdb.Stats(); st.InUse != 0 || st.OpenConnections != opened {
				t.Fatalf("%s: pool state after the failure: %+v (opened %d)", f.name, st, opened)
			}
			if got := backendPID(t, wdb); got != pid {
				t.Fatalf("%s: the connection was replaced (%d -> %d)", f.name, pid, got)
			}
			if got := snapshot(t, db); got != "1/1/n1/10/new;2/1/n2/20/new;3/1/n3/30/new;4/1/n4/40/new;" {
				t.Fatalf("%s: the failed transaction left its changes behind: %s", f.name, got)
			}
			// ... and the next pipeline is a normal one-turn transaction again
			cost = measure(t, wdb, turns, func() {
				if err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					p.AddScoreOne(1, 1).AssertRows(1)
					p.AddScoreOne(-1, 1).AssertRows(1)
					return nil
				}); err != nil {
					t.Fatalf("%s: pipeline after the failure: %v", f.name, err)
				}
			})
			if cost != 1 {
				t.Fatalf("%s: the pipeline after a failure cost %d turns", f.name, cost)
			}
		}
		if e.family == famPostgres || e.family == famYugabyte {
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'").Scan(&n); err != nil || n != 0 {
				t.Fatalf("%d sessions are stuck in a transaction (%v)", n, err)
			}
		}

		// many failures in a row must not leak connections
		for i := 0; i < 100; i++ {
			err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { p.AddScoreOne(1, 999).AssertFound(); return nil })
			if !errors.Is(err, sqlgen.ErrAssertionFailed) {
				t.Fatalf("iteration %d: %v", i, err)
			}
		}
		if st := wdb.Stats(); st.InUse != 0 || st.OpenConnections != opened || st.MaxIdleClosed != 0 {
			t.Fatalf("pool after 100 failures: %+v", st)
		}
		if st := q.CacheStats(); st.SequentialPipelines != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})
}

// A write-write conflict that the server detects while the batch is running (PostgreSQL: concurrent
// update at REPEATABLE READ, SQLSTATE 40001) is retried by WithTxRetry and the retry succeeds.
func TestRealEngineWireRetriesAConflictDetectedMidBatch(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		wdb, turns := countingDB(t, e.dsn, true)
		wdb.SetMaxOpenConns(4)
		q := pgq.New(wdb)
		defer q.Close()

		holder, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Rollback()
		if _, err := holder.ExecContext(ctx, "UPDATE sg_items SET score = score + 1 WHERE id = 1"); err != nil {
			t.Fatal(err)
		}

		var attempts atomic.Int64
		repeatable := &sql.TxOptions{Isolation: sql.LevelRepeatableRead}
		retry := sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 5, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})
		cost := measure(t, wdb, turns, func() {
			done := make(chan error, 1)
			go func() {
				done <- q.PipelineTx(ctx, repeatable, func(p *pgq.Pipeline) error {
					attempts.Add(1)
					p.AddScoreOne(10, 1).AssertRows(1)
					return nil
				}, retry)
			}()
			// release the row lock, by committing, once the pipeline's UPDATE waits for it
			waitBlocked(t, e, db, holder, "sg_items")
			if err := holder.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("PipelineTx: %v", err)
			}
		})
		t.Logf("%s: %d attempt(s), %d turn(s)", e.name, attempts.Load(), cost)
		if e.family == famPostgres && attempts.Load() != 2 {
			t.Fatalf("expected the concurrent-update error to cost exactly one retry, attempts = %d", attempts.Load())
		}
		// one turn per attempt, the failed ones included; on CockroachDB a failed one pays a ROLLBACK too
		perFailed := int64(1)
		if e.family == famCockroach {
			perFailed = 2
		}
		if want := 1 + (attempts.Load()-1)*perFailed; cost != want {
			t.Fatalf("%d attempts cost %d turns, want %d", attempts.Load(), cost, want)
		}
		if got := snapshot(t, db); got != "1/1/n1/21/new;2/1/n2/20/new;3/1/n3/30/new;4/1/n4/40/new;" {
			t.Fatalf("state = %s", got)
		}
		st := q.CacheStats()
		if st.WirePipelines != uint64(attempts.Load()) || st.SequentialPipelines != 0 {
			t.Fatalf("stats = %+v after %d attempts", st, attempts.Load())
		}
		if s := wdb.Stats(); s.InUse != 0 {
			t.Fatalf("pool = %+v", s)
		}
	})
}

// waitBlocked waits until a session waits for a lock of holder, a transaction that has updated a row of table.
// PostgreSQL names the blocker; on CockroachDB and YugabyteDB it is any wait for a lock on table, which only
// the calling test writes.
func waitBlocked(t *testing.T, e engine, db *sql.DB, holder *sql.Tx, table string) {
	t.Helper()
	ctx := ctxT(t)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var q string
	switch e.family {
	case famPostgres:
		var pid int
		if err := holder.QueryRow("SELECT pg_backend_pid()").Scan(&pid); err != nil {
			t.Fatal(err)
		}
		q = fmt.Sprintf("SELECT COUNT(*) FROM pg_stat_activity WHERE %d = ANY(pg_blocking_pids(pid))", pid)
	case famCockroach:
		q = fmt.Sprintf("SELECT COUNT(*) FROM crdb_internal.cluster_locks WHERE database_name = current_database() AND table_name = '%s' AND NOT granted", table)
	case famYugabyte:
		// pg_locks leaves out transactions younger than 1s by default
		if _, err := conn.ExecContext(ctx, "SET yb_locks_min_txn_age = '0'"); err != nil {
			t.Fatal(err)
		}
		defer func() { _, _ = conn.ExecContext(ctx, "RESET yb_locks_min_txn_age") }()
		q = fmt.Sprintf("SELECT COUNT(*) FROM pg_locks WHERE NOT granted AND relation = '%s'::regclass", table)
	default:
		t.Fatalf("waitBlocked: unsupported engine %s", e.name)
	}
	eventually(t, "a session waits for the holder's lock", func() bool {
		var n int
		if err := conn.QueryRowContext(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n > 0
	})
}

// An error raised by the COMMIT itself (a deferred constraint trigger that fails with
// serialization_failure) is retried like any other retryable failure, and costs one turn per attempt.
func TestRealEngineWireRetriesAnErrorRaisedAtCommit(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.family != famPostgres {
			t.Skip("needs deferred constraint triggers (PostgreSQL; CockroachDB and YugabyteDB have no CREATE CONSTRAINT TRIGGER)")
		}
		seedItems(t, db)
		seq, fn := uniqueName("sg_commit_seq"), uniqueName("sg_commit_fn")
		mustExec(t, db, "CREATE SEQUENCE "+seq)
		mustExec(t, db, fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF nextval('%s') <= 2 THEN
					RAISE EXCEPTION 'simulated commit-time conflict' USING ERRCODE = '40001';
				END IF;
				RETURN NULL;
			END $$`, fn, seq))
		mustExec(t, db, fmt.Sprintf("CREATE CONSTRAINT TRIGGER sg_commit_trg AFTER INSERT ON sg_items DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION %s()", fn))
		t.Cleanup(func() {
			_, _ = db.Exec("DROP TRIGGER IF EXISTS sg_commit_trg ON sg_items")
			_, _ = db.Exec("DROP FUNCTION IF EXISTS " + fn + "()")
			_, _ = db.Exec("DROP SEQUENCE IF EXISTS " + seq)
		})
		ctx := ctxT(t)
		wdb, turns := countingDB(t, e.dsn, true)
		q := pgq.New(wdb)
		defer q.Close()
		pid := backendPID(t, wdb)

		// without retries the caller sees the server's error, unwrapped
		err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { p.InsertItem(100, 1, "x", 0, "x"); return nil })
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "40001" || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || !genrt.IsRetryableTxError(err, false) {
			t.Fatalf("err = %v", err)
		}
		// with retries it takes one more failing attempt, then succeeds
		attempts := 0
		cost := measure(t, wdb, turns, func() {
			err = q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
				attempts++
				p.InsertItem(101, 1, "y", 0, "x").AssertRows(1)
				return nil
			}, sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 5, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}))
		})
		if err != nil {
			t.Fatalf("PipelineTx with retries: %v", err)
		}
		if attempts != 2 || cost != 2 {
			t.Fatalf("attempts = %d, turns = %d; want 2 and 2 (one failing COMMIT, one good attempt)", attempts, cost)
		}
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM sg_items WHERE id IN (100, 101)").Scan(&n); err != nil || n != 1 {
			t.Fatalf("rows = %d, %v (only the committed attempt may remain)", n, err)
		}
		if got := backendPID(t, wdb); got != pid || wdb.Stats().InUse != 0 {
			t.Fatalf("connection replaced or leaked: pid %d -> %d, %+v", pid, got, wdb.Stats())
		}
	})
}

// 16 goroutines of contended transfers through the single-round-trip path: money is conserved, every
// transaction went over the wire path, and the pool is whole afterwards.
func TestRealEngineWireContendedTransfersConserveMoney(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		setupItems(t, db)
		ctx := ctxT(t)
		if e.family == famPostgres {
			fastDeadlocks(t, db) // before the pool below: sessions pick the setting up when they start
		}
		wdb := openWire(t, e.dsn, true)
		wdb.SetMaxOpenConns(8)
		wdb.SetMaxIdleConns(8)
		a := newPgqAPI(wdb)
		defer a.Close()
		const accounts, start = 6, 1000
		rows := make([]item, accounts)
		for i := range rows {
			rows[i] = item{ID: int64(i + 1), OrgID: 1, Name: fmt.Sprintf("acct-%d", i), Score: start, Status: "active"}
		}
		if err := a.Insert(ctx, rows); err != nil {
			t.Fatal(err)
		}
		pol := sqlgen.TxRetryPolicy{MaxRetries: 200, BaseDelay: time.Millisecond, MaxDelay: 20 * time.Millisecond}
		workers, perWorker := 16, 40
		if e.family == famCockroach {
			workers, perWorker = 8, 12 // optimistic restarts under this much contention are slow; keep CI fast
		}
		var failed, transfers atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < workers; g++ {
			wg.Add(1)
			go func(seed uint64) {
				defer wg.Done()
				r := rand.New(rand.NewPCG(seed, seed*7+1))
				for i := 0; i < perWorker; i++ {
					from, to := int64(r.IntN(accounts)+1), int64(r.IntN(accounts)+1)
					if from == to {
						continue
					}
					transfers.Add(1)
					// opposing lock orders across goroutines: deadlocks / serialization failures are routine
					if err := a.PipelineTransfer(ctx, from, to, int64(r.IntN(5)+1), pol); err != nil {
						failed.Add(1)
						t.Errorf("PipelineTransfer %d->%d: %v", from, to, err)
					}
				}
			}(uint64(g + 1))
		}
		wg.Wait()
		var sum int64
		if err := db.QueryRow("SELECT SUM(score) FROM sg_items").Scan(&sum); err != nil {
			t.Fatal(err)
		}
		if sum != accounts*start {
			t.Fatalf("money not conserved: sum = %d, want %d (failed transfers: %d)", sum, accounts*start, failed.Load())
		}
		st := a.CacheStats()
		t.Logf("%s: %d transfers, %d pipeline attempts (%d retries), pool %+v", e.name, transfers.Load(), st.WirePipelines, int64(st.WirePipelines)-transfers.Load(), wdb.Stats())
		if st.SequentialPipelines != 0 || st.WirePipelines < uint64(transfers.Load()) {
			t.Fatalf("stats = %+v for %d transfers", st, transfers.Load())
		}
		if s := wdb.Stats(); s.InUse != 0 || s.OpenConnections > 8 {
			t.Fatalf("pool after the run: %+v", s)
		}
	})
}

// CacheStats tells the two paths apart: the same pipeline counts as wire on a pgxwire handle and as
// sequential on a plain pgx handle, whether it runs in PipelineTx, standalone or in a user transaction.
func TestRealEngineCacheStatsReportTheExecutionPath(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		for _, wire := range []bool{true, false} {
			q := pgq.New(openWire(t, e.dsn, wire))
			var want [2]uint64
			bump := func() {
				if wire {
					want[0]++
				} else {
					want[1]++
				}
			}
			if err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { p.AddScoreOne(1, 1); return nil }); err != nil {
				t.Fatal(err)
			}
			bump()
			p := q.Pipeline(ctx)
			p.AddScoreOne(1, 1)
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
			bump()
			// a failed flush still ran on its path; an empty or unbuildable one ran on none
			if err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { p.AddScoreOne(1, 999).AssertFound(); return nil }); !errors.Is(err, sqlgen.ErrAssertionFailed) {
				t.Fatalf("err = %v", err)
			}
			bump()
			if err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { return errors.New("nothing queued") }); err == nil {
				t.Fatal("expected the callback's error")
			}
			st := q.CacheStats()
			if got := [2]uint64{st.WirePipelines, st.SequentialPipelines}; got != want {
				t.Fatalf("wire=%v: stats {wire, sequential} = %v, want %v", wire, got, want)
			}
			q.Close()
		}
	})
}
