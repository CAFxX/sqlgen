package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/integration/myq"
	"github.com/CAFxX/sqlgen/integration/pgq"
	"github.com/CAFxX/sqlgen/runtime"
)

// scopeOps are the statements of one transaction scope, whichever generated package runs it.
type scopeOps struct {
	tx       *sql.Tx
	bump     func(id int64) error    // one plain statement: UPDATE ... WHERE id
	insert   func(id int64) error    // one plain statement
	pipeBump func(id int64) error    // the same UPDATE, as a pipeline flushed in the scope
	guard    func(id int64) error    // pipeBump with an assertion that the row exists
	get      func(id int64) error    // a single-row SELECT
	iterate  func(ids []int64) error // a streamed SELECT: the error ends the iteration
}

type scopeRunner func(ctx context.Context, opts *sql.TxOptions, fn func(scopeOps) error, ro ...runtime.TxOption) error

func newScopeRunner(t *testing.T, e engine, db *sql.DB) scopeRunner {
	t.Helper()
	if e.isPG() {
		q := pgq.New(db)
		t.Cleanup(func() { _ = q.Close() })
		return func(ctx context.Context, opts *sql.TxOptions, fn func(scopeOps) error, ro ...runtime.TxOption) error {
			return q.InTx(ctx, opts, func(tq *pgq.Queries) error {
				return fn(scopeOps{
					tx:   tq.Tx(),
					bump: func(id int64) error { _, err := tq.AddScoreOne(ctx, 1, id); return err },
					insert: func(id int64) error {
						_, err := tq.InsertItem(ctx, id, 1, "late", 0, "new")
						return err
					},
					pipeBump: func(id int64) error { p := tq.Pipeline(ctx); p.AddScoreOne(1, id); return p.Flush() },
					guard:    func(id int64) error { p := tq.Pipeline(ctx); p.AddScoreOne(1, id).AssertRows(1); return p.Flush() },
					get:      func(id int64) error { _, err := tq.GetItem(ctx, id); return err },
					iterate: func(ids []int64) (err error) {
						for _, e := range tq.ItemsByIDsSeq(ctx, ids) {
							err = e
						}
						return err
					},
				})
			}, ro...)
		}
	}
	q := myq.New(db)
	t.Cleanup(func() { _ = q.Close() })
	return func(ctx context.Context, opts *sql.TxOptions, fn func(scopeOps) error, ro ...runtime.TxOption) error {
		return q.InTx(ctx, opts, func(tq *myq.Queries) error {
			return fn(scopeOps{
				tx:   tq.Tx(),
				bump: func(id int64) error { _, err := tq.AddScoreOne(ctx, 1, id); return err },
				insert: func(id int64) error {
					_, err := tq.InsertItem(ctx, id, 1, "late", 0, "new")
					return err
				},
				pipeBump: func(id int64) error { p := tq.Pipeline(ctx); p.AddScoreOne(1, id); return p.Flush() },
				guard:    func(id int64) error { p := tq.Pipeline(ctx); p.AddScoreOne(1, id).AssertRows(1); return p.Flush() },
				get:      func(id int64) error { _, err := tq.GetItem(ctx, id); return err },
				iterate: func(ids []int64) (err error) {
					for _, e := range tq.ItemsByIDsSeq(ctx, ids) {
						err = e
					}
					return err
				},
			})
		}, ro...)
	}
}

// openScopeDB opens e through the plain driver or its wire driver (a pipeline flushed in a scope then takes
// the wrapped connector's path).
func openScopeDB(t *testing.T, e engine, plain *sql.DB, dsn string, wire bool) *sql.DB {
	t.Helper()
	switch {
	case !wire:
		return plain
	case e.isPG():
		return openWire(t, dsn, true)
	default:
		return openMyWire(t, dsn, true)
	}
}

var scopeRetry = runtime.WithTxRetry(runtime.TxRetryPolicy{MaxRetries: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})

// TestRealEngineTxScope: what a transaction scope does with the errors of real servers. One table per engine
// serves every case (DDL is what these cost on the distributed engines).
func TestRealEngineTxScope(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		mustExec(t, db, "DROP TABLE IF EXISTS sg_items")
		mustExec(t, db, itemsDDL)
		t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS sg_items") })
		setupScopeRows(t, db)
		for _, c := range []struct {
			name string
			run  func(t *testing.T, e engine, db *sql.DB)
		}{
			{"swallowed conflict is retried", testSwallowedConflictRetriesTheScope},
			{"returned raw conflict is retried", testRawConflictReturnedIsRetried},
			{"swallowed statement errors", testSwallowedStatementErrors},
			{"swallowed pipeline guard", testSwallowedPipelineGuardDoomsTheScope},
			{"MariaDB snapshot conflict", testMariaDBSnapshotConflictAbortsTheScope},
		} {
			t.Run(c.name, func(t *testing.T) {
				mustExec(t, db, "DELETE FROM sg_items WHERE id >= 100")
				mustExec(t, db, "UPDATE sg_items SET score = 0")
				c.run(t, e, db)
			})
		}
	})
}

// setupScopeRows inserts rows 1 to 15.
func setupScopeRows(t *testing.T, db *sql.DB) {
	t.Helper()
	var sb strings.Builder
	sb.WriteString("INSERT INTO sg_items (id, org_id, name, score, status) VALUES (1, 1, 'r', 0, 'new')")
	for id := 2; id <= 15; id++ {
		fmt.Fprintf(&sb, ", (%d, 1, 'r', 0, 'new')", id)
	}
	mustExec(t, db, sb.String())
}

func scoreAndCount(t *testing.T, db *sql.DB, late int64) (s1, s2 int64, n int) {
	t.Helper()
	if err := db.QueryRow("SELECT (SELECT score FROM sg_items WHERE id = 1), (SELECT score FROM sg_items WHERE id = 2), (SELECT COUNT(*) FROM sg_items WHERE id = "+fmt.Sprint(late)+")").Scan(&s1, &s2, &n); err != nil {
		t.Fatal(err)
	}
	return
}

// snapshotRow2 reads the row that provokeConflict then changes behind a PostgreSQL-family scope (CockroachDB
// would otherwise move the transaction past the change instead of failing it). MySQL's deadlock needs nothing.
func snapshotRow2(e engine, o scopeOps) error {
	if !e.isPG() {
		return nil
	}
	return o.get(2)
}

// provokeConflict makes the next statement the caller runs through victim fail with the engine's
// transaction-aborting conflict: a deadlock on the MySQL family (the other transaction is much heavier, so
// InnoDB picks the scope's whatever arrives first), a serialization failure on PostgreSQL (the caller's scope
// is REPEATABLE READ and has read row 2). The caller holds row 1. No timing is involved.
func provokeConflict(t *testing.T, e engine, db *sql.DB, victim func() error) error {
	t.Helper()
	ctx := ctxT(t)
	if e.isPG() {
		mustExec(t, db, "UPDATE sg_items SET score = score WHERE id = 2")
		return victim()
	}
	other, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Rollback() }()
	if _, err := other.ExecContext(ctx, "UPDATE sg_items SET score = score + 1 WHERE id BETWEEN 2 AND 14"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := other.ExecContext(ctx, "UPDATE sg_items SET score = score + 1 WHERE id = 1")
		done <- err
	}()
	verr := victim()
	if err := <-done; err != nil {
		t.Fatalf("the other transaction was the victim: %v", err)
	}
	return verr
}

// A conflict that aborts the server transaction, swallowed by the callback: nothing else of the scope reaches
// the server (on MySQL it would run in autocommit), COMMIT is not attempted, and the conflict drives the retry.
func testSwallowedConflictRetriesTheScope(t *testing.T, e engine, plain *sql.DB) {
	if e.family == famTiDB {
		t.Skip("TiDB picks the deadlock victim by arrival order, which cannot be forced without timing; its 1213 handling is the MySQL one")
	}
	for i, v := range []struct {
		name  string
		wire  bool
		reads bool // a locking read, which only the MySQL family's SERIALIZABLE has
		fail  func(o scopeOps) error
	}{
		{"statement", false, false, func(o scopeOps) error { return o.bump(2) }},
		{"pipeline", false, false, func(o scopeOps) error { return o.pipeBump(2) }},
		{"pipeline through the wire driver", true, false, func(o scopeOps) error { return o.pipeBump(2) }},
		{"single-row read", false, true, func(o scopeOps) error { return o.get(2) }},
		{"streamed read", false, true, func(o scopeOps) error { return o.iterate([]int64{2, 3, 4}) }},
	} {
		t.Run(v.name, func(t *testing.T) {
			if v.reads && e.isPG() {
				t.Skip("reads do not conflict on PostgreSQL; every server error aborts there alike")
			}
			if v.wire && e.family == famCockroach {
				t.Skip("covered by the PostgreSQL wire path")
			}
			mustExec(t, plain, "UPDATE sg_items SET score = 0")
			late := int64(100 + i)
			run := newScopeRunner(t, e, openScopeDB(t, e, plain, os.Getenv(e.env), v.wire))
			var iso *sql.TxOptions
			switch {
			case e.isPG():
				iso = &sql.TxOptions{Isolation: sql.LevelRepeatableRead}
			case v.reads:
				iso = &sql.TxOptions{Isolation: sql.LevelSerializable}
			}
			ctx := ctxT(t)
			attempts := 0
			var first, later error
			err := run(ctx, iso, func(o scopeOps) error {
				attempts++
				if err := o.bump(1); err != nil { // locks row 1
					return err
				}
				if attempts > 1 {
					if err := o.bump(2); err != nil {
						return err
					}
					return o.insert(late)
				}
				if err := snapshotRow2(e, o); err != nil {
					return err
				}
				first = provokeConflict(t, e, plain, func() error { return v.fail(o) })
				later = o.insert(late) // swallowed too
				return nil
			}, scopeRetry)
			if first == nil {
				t.Fatal("no conflict was provoked")
			}
			if !errors.Is(later, runtime.ErrTxAborted) || !errors.Is(later, first) {
				t.Errorf("statement after the conflict: %v, want it refused, wrapping %v", later, first)
			}
			if err != nil || attempts != 2 {
				t.Errorf("scope: err = %v after %d attempts, want the retry to succeed", err, attempts)
			}
			if s1, s2, n := scoreAndCount(t, plain, late); s1 != 1 || s2 != 1 || n != 1 {
				t.Errorf("score(1) = %d, score(2) = %d, late rows = %d, want exactly the second attempt's writes", s1, s2, n)
			}
		})
	}
}

// A deadlock of a statement the application ran itself on Tx() is a typed database error: returned by the
// callback, it is retried.
func testRawConflictReturnedIsRetried(t *testing.T, e engine, db *sql.DB) {
	if e.family == famTiDB {
		t.Skip("TiDB picks the deadlock victim by arrival order")
	}
	var iso *sql.TxOptions
	if e.isPG() {
		iso = &sql.TxOptions{Isolation: sql.LevelRepeatableRead}
	}
	ctx := ctxT(t)
	attempts := 0
	err := newScopeRunner(t, e, db)(ctx, iso, func(o scopeOps) error {
		attempts++
		if err := o.bump(1); err != nil {
			return err
		}
		raw := func() error {
			_, err := o.tx.ExecContext(ctx, "UPDATE sg_items SET score = score + 1 WHERE id = 2")
			return err
		}
		if attempts > 1 {
			return raw()
		}
		if err := snapshotRow2(e, o); err != nil {
			return err
		}
		return fmt.Errorf("raw statement: %w", provokeConflict(t, e, db, raw))
	}, scopeRetry)
	if err != nil || attempts != 2 {
		t.Fatalf("err = %v after %d attempts, want the retry to succeed", err, attempts)
	}
}

// Errors that only undo their statement leave the transaction usable: a duplicate key on the MySQL family, and
// its lock wait timeout unless the server runs with innodb_rollback_on_timeout. On PostgreSQL every error
// aborts the transaction: swallowed, the scope fails with it instead of "commit resulted in rollback".
// A failed assertion is not the database's error and aborts nothing on the server, yet InTx must not commit a
// scope in which a pipeline failed, on the sequential path or through the wire driver.
func testSwallowedPipelineGuardDoomsTheScope(t *testing.T, e engine, plain *sql.DB) {
	for _, wire := range []bool{false, true} {
		run := newScopeRunner(t, e, openScopeDB(t, e, plain, os.Getenv(e.env), wire))
		attempts := 0
		var first, later error
		err := run(ctxT(t), nil, func(o scopeOps) error {
			attempts++
			if err := o.bump(1); err != nil {
				return err
			}
			first = o.guard(999)
			later = o.insert(100)
			return nil
		}, scopeRetry)
		if !errors.Is(first, runtime.ErrAssertionFailed) || !errors.Is(later, runtime.ErrTxRollbackOnly) || errors.Is(later, runtime.ErrTxAborted) ||
			!errors.Is(err, first) || attempts != 1 {
			t.Fatalf("wire %v: guard = %v, later = %v, scope = %v after %d attempts", wire, first, later, err, attempts)
		}
		if s1, _, n := scoreAndCount(t, plain, 100); s1 != 0 || n != 0 {
			t.Fatalf("wire %v: a rollback-only scope left score(1) = %d, late rows = %d", wire, s1, n)
		}
	}
}

func testSwallowedStatementErrors(t *testing.T, e engine, db *sql.DB) {
	run := newScopeRunner(t, e, db)
	ctx := ctxT(t)
	attempts := 0
	if e.isPG() {
		var dup, later error
		err := run(ctx, nil, func(o scopeOps) error {
			attempts++
			if err := o.bump(1); err != nil {
				return err
			}
			dup = o.insert(2)
			later = o.insert(100)
			return nil
		}, scopeRetry)
		var failed *runtime.TxFailedError
		if dup == nil || !errors.Is(later, runtime.ErrTxAborted) || !errors.As(err, &failed) || !errors.Is(err, dup) || attempts != 1 {
			t.Fatalf("duplicate = %v, later = %v, scope = %v after %d attempts", dup, later, err, attempts)
		}
		if s1, _, n := scoreAndCount(t, db, 100); s1 != 0 || n != 0 {
			t.Fatalf("an aborted scope left score(1) = %d, late rows = %d", s1, n)
		}
		return
	}
	var wholeTx bool
	if err := db.QueryRow("SELECT @@innodb_rollback_on_timeout").Scan(&wholeTx); err != nil {
		t.Fatal(err)
	}
	timeout := 1 // seconds: the least MySQL and TiDB accept
	if e.family == famMariaDB {
		timeout = 0
	}
	holder, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, "UPDATE sg_items SET score = score + 1 WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	var dup, slow, later error
	err = run(ctx, nil, func(o scopeOps) error {
		attempts++
		if err := o.bump(1); err != nil {
			return err
		}
		dup = o.insert(1)
		var before int
		if err := o.tx.QueryRowContext(ctx, "SELECT @@innodb_lock_wait_timeout").Scan(&before); err != nil {
			return err
		}
		if _, err := o.tx.ExecContext(ctx, fmt.Sprintf("SET innodb_lock_wait_timeout = %d", timeout)); err != nil {
			return err
		}
		slow = o.bump(2)
		if _, err := o.tx.ExecContext(ctx, fmt.Sprintf("SET innodb_lock_wait_timeout = %d", before)); err != nil {
			return err
		}
		later = o.insert(100)
		return nil
	})
	if dup == nil || slow == nil || !strings.Contains(slow.Error(), "1205") {
		t.Fatalf("duplicate = %v, timeout = %v", dup, slow)
	}
	s1, _, n := scoreAndCount(t, db, 100)
	if wholeTx {
		if !errors.Is(later, runtime.ErrTxAborted) || !errors.Is(err, slow) || s1 != 0 || n != 0 {
			t.Fatalf("innodb_rollback_on_timeout: later = %v, scope = %v, score(1) = %d, late rows = %d", later, err, s1, n)
		}
	} else if later != nil || err != nil || attempts != 1 || s1 != 1 || n != 1 {
		t.Fatalf("later = %v, scope = %v after %d attempts, score(1) = %d, late rows = %d", later, err, attempts, s1, n)
	}
}

// MariaDB with innodb_snapshot_isolation (11.6+) rolls the transaction back when it finds a row changed since
// the snapshot (1020).
func testMariaDBSnapshotConflictAbortsTheScope(t *testing.T, e engine, db *sql.DB) {
	var on bool
	if e.family != famMariaDB || db.QueryRow("SELECT @@innodb_snapshot_isolation").Scan(&on) != nil || !on {
		t.Skip("no innodb_snapshot_isolation")
	}
	ctx := ctxT(t)
	attempts := 0
	var first, later error
	err := newScopeRunner(t, e, db)(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead}, func(o scopeOps) error {
		attempts++
		if err := o.get(3); err != nil { // the snapshot
			return err
		}
		if attempts == 1 {
			mustExec(t, db, "UPDATE sg_items SET score = score + 1 WHERE id = 3")
		}
		err := o.bump(3)
		if attempts > 1 {
			return err
		}
		first, later = err, o.insert(100)
		return nil
	}, scopeRetry)
	if first == nil || !errors.Is(later, runtime.ErrTxAborted) || !errors.Is(later, first) || err != nil || attempts != 2 {
		t.Fatalf("first = %v, later = %v, scope = %v after %d attempts", first, later, err, attempts)
	}
	if _, _, n := scoreAndCount(t, db, 100); n != 0 {
		t.Fatal("the statement after the conflict ran outside the transaction")
	}
}
