package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"path/filepath"
	"strings"
	"testing"
)

type unsentError struct{ safe bool }

func (e unsentError) Error() string     { return "conn closed" }
func (e unsentError) SafeToRetry() bool { return e.safe }

type numberError uint16

func (e numberError) Error() string  { return fmt.Sprintf("server error %d", uint16(e)) }
func (e numberError) Number() uint16 { return uint16(e) }

// commitAnswer is one way a COMMIT can fail: whether it proves that nothing was committed, whether the proof is
// of a transient failure, which a retry policy runs again, and whether it is a lost connection, which one runs
// again when it comes ahead of the COMMIT.
type commitAnswer struct {
	err                    error
	refused, retried, lost bool
}

func commitAnswers() []commitAnswer {
	var out []commitAnswer
	add := func(refused, retried bool, errs ...error) {
		for _, e := range errs {
			out = append(out, commitAnswer{err: e, refused: refused, retried: retried})
		}
	}
	state := func(codes ...string) (errs []error) {
		for _, c := range codes {
			errs = append(errs, &mockError{msg: "server error " + c, sqlState: c})
		}
		return errs
	}
	number := func(codes ...int) (errs []error) {
		for _, c := range codes {
			errs = append(errs, numberError(c), &mockError{msg: fmt.Sprintf("server error %d", c), errCode: c})
		}
		return errs
	}
	text := func(msgs ...string) (errs []error) {
		for _, m := range msgs {
			errs = append(errs, errors.New(m))
		}
		return errs
	}
	lost := func(refused bool, errs ...error) {
		for _, e := range errs {
			out = append(out, commitAnswer{err: e, refused: refused, lost: true})
		}
	}
	// unknown: the connection and the context, which also hide whatever code comes with them
	lost(false, io.EOF, io.ErrUnexpectedEOF, driver.ErrBadConn, &mockNetError{msg: "i/o timeout"},
		&net.OpError{Op: "read", Err: errors.New("connection reset by peer")},
		errors.Join(&mockError{msg: "serialize", sqlState: "40001"}, io.ErrUnexpectedEOF), unsentError{false},
		errors.New("invalid connection")) // go-sql-driver's ErrInvalidConn
	add(false, false, context.Canceled, context.DeadlineExceeded, errors.New("something the driver made up"))
	// unknown: server codes that prove nothing, even with a text that sounds transient
	add(false, false, state("40003", "XXA00", "XX000", "08006", "08007", "57P01", "57P02", "57014", "58030", "53100", "ZZ999", "40")...)
	add(false, false, &mockError{msg: "result is ambiguous: restart transaction", sqlState: "40003"})
	// unknown: one code that proves nothing among others that would, in either order
	conflicting := state("40001", "40003")
	add(false, false, errors.Join(conflicting[0], conflicting[1]), errors.Join(conflicting[1], conflicting[0]),
		fmt.Errorf("%w; then %w", numberError(1213), numberError(1180)))
	// unknown: an error without a code is not proof for what its text happens to mention
	add(false, false, text("COMMIT result unknown; do not restart transaction", "deadlock detected? the reply was lost",
		"Error 1213 (40001): Deadlock found when trying to get lock", "database is locked (5) (SQLITE_BUSY)")...)
	add(false, false, number(1105, 1180, 3100, 1053, 1317, 1927, 2013, 1030)...)
	// refused, transient
	add(true, true, state("40001", "40P01", "55P03")...)
	add(true, true, number(1213, 1205, 1020, 9007, 8022)...)
	add(true, true, &mockError{msg: "busy", errCode: 5}, &mockError{msg: "locked", errCode: 262})
	add(true, true, text("database is locked", "database table is locked")...) // mattn/go-sqlite3 has no code method
	// refused, permanent
	add(true, false, state("23505", "23503", "23000", "22003", "40000", "40002", "25P02", "25006", "0A000", "P0001", "42501", "21000", "27000", "09000", "2F000", "38000", "39000", "44000", "54000")...)
	add(true, false, number(1062, 1451, 1452, 3819, 4025, 1206, 1614, 1290, 1792, 3101, 8004, 8028)...)
	add(true, false, text("commit unexpectedly resulted in rollback", "pq: Could not complete operation in a failed transaction")...)
	add(true, false, sql.ErrTxDone)
	lost(true, unsentError{true}) // pgx: the connection was found closed, nothing sent
	return out
}

// wrapped is err behind a few layers of the wrapping drivers do: classification must not depend on it.
func wrapped(err error) error {
	for range rand.IntN(3) {
		err = fmt.Errorf("driver: %w", err)
	}
	return err
}

// commitRun commits once, its COMMIT failing with fault (before: what precedes it fails instead), counting the
// attempts.
type commitRun func(fault error, before bool, opts []TxOption, attempt func()) error

// commitPath is one way the runtime commits. open makes the database the cases of a test share.
type commitPath struct {
	name    string
	retries bool // it takes a retry policy
	open    func(t *testing.T) commitRun
}

// commitDB is a database whose next transaction fails as told.
type commitDB struct {
	db    *sql.DB
	cache *StmtCache
	fail  func(fault error, before bool)
}

func newSequentialCommitDB(t *testing.T) commitDB {
	cfg := &mockDriverConfig{}
	db, cache := newWireTxDB(t, cfg)
	return sequentialCommitDB(cfg, db, cache)
}

// With WithWire(WireOff) a connection that runs whole transactions is not asked to: database/sql commits.
func newWireOffCommitDB(t *testing.T) commitDB {
	cfg := &mockDriverConfig{enableWireTx: true, wireTxHandler: func(context.Context, *sql.TxOptions, []PipelineOp) error {
		return errors.New("a batch was sent with WithWire(WireOff)")
	}}
	cache := NewStmtCache(WithWire(WireOff))
	t.Cleanup(func() { _ = cache.Close() })
	return sequentialCommitDB(cfg, newMockDB(t, cfg), cache)
}

// sequentialCommitDB fails the statements or the COMMIT that database/sql sends on db, as cfg tells its driver.
func sequentialCommitDB(cfg *mockDriverConfig, db *sql.DB, cache *StmtCache) commitDB {
	return commitDB{db, cache, func(fault error, before bool) {
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		cfg.failExec, cfg.failCommit = nil, fault
		if before {
			cfg.failExec, cfg.failCommit = fault, nil
		}
	}}
}

// A wire driver reports a failure at (or after) the COMMIT as a *CommitError, one before it as is.
func newWireCommitDB(t *testing.T) commitDB {
	var answer error // the handler runs on the goroutine that flushes
	db, cache := newWireTxDB(t, &mockDriverConfig{
		enableWireTx:  true,
		wireTxHandler: func(context.Context, *sql.TxOptions, []PipelineOp) error { return answer },
	})
	return commitDB{db, cache, func(fault error, before bool) {
		if answer = fault; !before {
			answer = &CommitError{Err: fault}
		}
	}}
}

func commitPaths() []commitPath {
	desc := engineExecDesc(EnginePostgres)
	queue := func(attempt func()) func(*Pipeline) error {
		return func(p *Pipeline) error { attempt(); queueOn(p, desc); return nil }
	}
	var paths []commitPath
	add := func(name string, retries bool, open func(*testing.T) commitDB, run func(d commitDB, opts []TxOption, attempt func()) error) {
		paths = append(paths, commitPath{name, retries, func(t *testing.T) commitRun {
			d := open(t)
			return func(fault error, before bool, opts []TxOption, attempt func()) error {
				d.fail(fault, before)
				return run(d, opts, attempt)
			}
		}})
	}
	for _, lane := range scopeLanes {
		add(lane.name+" InTx", true, newSequentialCommitDB, func(d commitDB, opts []TxOption, attempt func()) error {
			return lane.inTx(d.db, d.cache, opts, func(tc *TxStmtCache) error {
				attempt()
				return lane.run(d.db, d.cache, tc, EnginePostgres, func(p *Pipeline) { queueOn(p, desc) })
			})
		})
		pipelineTx := func(d commitDB, opts []TxOption, attempt func()) error {
			return lane.pipelineTx(d.db, d.cache, opts, queue(attempt))
		}
		add(lane.name+" PipelineTx, sequential", true, newSequentialCommitDB, pipelineTx)
		add(lane.name+" PipelineTx, one round trip", true, newWireCommitDB, pipelineTx)
		add(lane.name+" PipelineTx, WireOff", true, newWireOffCommitDB, pipelineTx)
	}
	for name, open := range map[string]func(*testing.T) commitDB{"sequential": newSequentialCommitDB, "one round trip": newWireCommitDB} {
		add("DB.Pipeline, "+name, false, open, func(d commitDB, _ []TxOption, attempt func()) error {
			return DBPipeline(context.Background(), &DB{db: d.db, cache: d.cache}, queue(attempt))
		})
		add("generated Flush, "+name, false, open, func(d commitDB, _ []TxOption, attempt func()) error {
			p := NewPipeline(context.Background(), d.db, d.cache, nil, true, EnginePostgres)
			attempt()
			future := queueOn(p, desc)
			err := p.Flush()
			if _, ferr := future.Result(); err != nil && errors.Is(ferr, ErrCommitOutcomeUnknown) != errors.Is(err, ErrCommitOutcomeUnknown) {
				return fmt.Errorf("the future says %v, Flush %v", ferr, err) // wraps nothing: the test fails
			}
			return err
		})
	}
	paths = append(paths, commitPath{"CommitTx of a chunked statement", false, func(t *testing.T) commitRun {
		d := newSequentialCommitDB(t)
		return func(fault error, before bool, _ []TxOption, attempt func()) error {
			d.fail(fault, false)
			tx, err := d.db.BeginTx(context.Background(), nil)
			if err != nil {
				return err
			}
			attempt()
			if before {
				_ = tx.Rollback()
				return fault // generated code returns the failed chunk's error itself
			}
			return CommitTx(context.Background(), tx)
		}
	}})
	return paths
}

// For every answer and every way to commit: the caller is told that the outcome is unknown exactly when the
// COMMIT was sent and nothing proves it did not happen; such a transaction runs once, whatever the retry
// policy; the driver's error stays reachable. A connection lost ahead of the COMMIT runs it again.
func TestCommitOutcome(t *testing.T) {
	t.Parallel()
	const retries = 2
	opts := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: retries, BaseDelay: 1, MaxDelay: 1})}
	for _, path := range commitPaths() {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			run := path.open(t)
			for _, a := range commitAnswers() {
				fault := wrapped(a.err)
				for _, before := range []bool{false, true} {
					attempts := 0
					err := run(fault, before, opts, func() { attempts++ })
					what := fmt.Sprintf("%v, before the COMMIT %v", fault, before)
					unknown := !before && !a.refused
					if got := errors.Is(err, ErrCommitOutcomeUnknown); got != unknown {
						t.Errorf("%s: unknown = %v, want %v (err %v)", what, got, unknown, err)
					}
					if !errors.Is(err, a.err) {
						t.Errorf("%s: the cause is lost: %v", what, err)
					}
					var marker *CommitError
					if errors.As(err, &marker) && !errors.As(fault, &marker) {
						t.Errorf("%s: the drivers' marker reached the caller: %v", what, err)
					}
					if unknown {
						if attempts != 1 || IsRetryableTxError(err, false) || retryableAttempt(err, false, []error{err}) {
							t.Errorf("%s: unknown, yet %d attempts or retryable", what, attempts)
						}
					}
					// ahead of the COMMIT only the lost connections are pinned: nothing of the COMMIT was sent
					if !before || a.lost {
						want := 1
						if path.retries && (!before && a.retried || before && a.lost) {
							want = 1 + retries
						}
						if attempts != want {
							t.Errorf("%s: %d attempts, want %d", what, attempts, want)
						}
					}
				}
			}
		})
	}
}

// A context found ended when the COMMIT is due: none is sent, so the outcome is not unknown.
func TestNoCommitOnAnEndedContext(t *testing.T) {
	t.Parallel()
	queue := func(p *Pipeline) error { queueOn(p, stepDesc); return nil }
	for name, c := range map[string]struct {
		statement int64 // during which the context ends; 0: the run ends it itself
		run       func(ctx context.Context, cancel func(), d *DB) error
	}{
		"InTx": {0, func(ctx context.Context, cancel func(), d *DB) error {
			return DBInTx(ctx, d, nil, func(Tx) error { cancel(); return nil })
		}},
		"CommitTx": {0, func(ctx context.Context, cancel func(), d *DB) error {
			tx, err := d.db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			cancel()
			return CommitTx(ctx, tx)
		}},
		"standalone Flush":      {1, func(ctx context.Context, _ func(), d *DB) error { return DBPipeline(ctx, d, queue) }},
		"sequential PipelineTx": {1, func(ctx context.Context, _ func(), d *DB) error { return DBPipelineTx(ctx, d, nil, queue) }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			drv, db := newStepDB(t, c.statement, nil)
			d := OpenDB(db, []CacheOption{WithPrepared(false)})
			t.Cleanup(func() { _ = DBClose(&d) })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if c.statement != 0 {
				go func() { <-drv.entered; cancel(); close(drv.release) }()
			}
			if err := c.run(ctx, cancel, &d); !errors.Is(err, context.Canceled) || errors.Is(err, ErrCommitOutcomeUnknown) || drv.commits.Load() != 0 {
				t.Fatalf("err = %v, %d commits", err, drv.commits.Load())
			}
		})
	}
}

// The error of an independent transaction a callback ran, whose outcome is unknown, never re-runs the
// enclosing one: that would run the inner work again.
func TestUnknownOutcomeIsNeverRetriedFurtherOut(t *testing.T) {
	t.Parallel()
	opts := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 3, BaseDelay: 1, MaxDelay: 1})}
	inner := newHandleDB(t, &mockDriverConfig{failCommit: &mockError{msg: "ambiguous: restart transaction", sqlState: "40003"}})
	outer := newHandleDB(t, &mockDriverConfig{})
	attempts := 0
	err := DBInTx(context.Background(), outer, opts, func(Tx) error {
		attempts++
		return fmt.Errorf("audit: %w", DBInTx(context.Background(), inner, opts, func(Tx) error { return nil }))
	})
	if !errors.Is(err, ErrCommitOutcomeUnknown) || attempts != 1 {
		t.Fatalf("err = %v after %d attempts", err, attempts)
	}
}

// The same on a real database (SQLite): a deferred foreign key refuses the COMMIT for good; a reader that holds
// its lock makes the COMMIT busy, which is proof enough to run the transaction again, exactly once more.
func TestCommitRefusedBySQLite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "commit.db")+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	exec := func(on interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}, query string) {
		t.Helper()
		if _, err := on.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(db, "CREATE TABLE p (id INTEGER PRIMARY KEY)")
	exec(db, "CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER NOT NULL REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)")
	d := OpenDB(db, nil)
	t.Cleanup(func() { _ = DBClose(&d) })
	opts := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 3, BaseDelay: 1, MaxDelay: 1})}
	attempts := 0

	err = DBInTx(ctx, &d, opts, func(tx Tx) error {
		attempts++
		exec(tx.tc.tx, "INSERT INTO c VALUES (1, 404)")
		return nil
	})
	if err == nil || errors.Is(err, ErrCommitOutcomeUnknown) || attempts != 1 || !strings.Contains(err.Error(), "FOREIGN KEY") {
		t.Fatalf("deferred foreign key: %v after %d attempts", err, attempts)
	}

	reader, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := reader.QueryRowContext(ctx, "SELECT count(*) FROM p").Scan(&n); err != nil {
		t.Fatal(err)
	}
	attempts = 0
	err = DBInTx(ctx, &d, opts, func(tx Tx) error {
		if attempts++; attempts == 2 {
			if err := reader.Rollback(); err != nil {
				return err
			}
		}
		exec(tx.tc.tx, "INSERT INTO p VALUES (1)")
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatalf("busy COMMIT: %v after %d attempts", err, attempts)
	}
	if err := db.QueryRow("SELECT count(*) FROM p").Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d rows, %v", n, err)
	}
}

// A driver that knows the outcome of a COMMIT is open whatever the code of the failure marks the failure
// itself: the runtime keeps that mark, once, and never takes the code for proof of a rollback.
func TestCommitUnknownMarkedByTheDriver(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{io.ErrUnexpectedEOF, &mockError{msg: "restart transaction", sqlState: "40001"}} {
		marked := fmt.Errorf("%w: %w", ErrCommitOutcomeUnknown, cause)
		if got := commitFailure(marked); got != marked || IsRetryableTxError(got, true) || !errors.Is(got, cause) {
			t.Errorf("%v: %v", cause, got)
		}
	}
}

func TestCommitUnknownMessage(t *testing.T) {
	t.Parallel()
	err := commitFailure(io.ErrUnexpectedEOF)
	if err.Error() != ErrCommitOutcomeUnknown.Error()+": unexpected EOF" || errors.Unwrap(err) != io.ErrUnexpectedEOF || commitFailure(nil) != nil {
		t.Fatalf("%v", err)
	}
}
