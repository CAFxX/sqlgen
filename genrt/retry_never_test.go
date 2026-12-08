package genrt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// sqliteBusy is a real SQLITE_BUSY of modernc.org/sqlite: its errors cannot be made by hand.
func sqliteBusy(t *testing.T) error {
	t.Helper()
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "busy.db")
	open := func() *sql.Conn {
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	holder, other := open(), open()
	if _, err := holder.ExecContext(ctx, "CREATE TABLE t (x INTEGER); BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	_, err := other.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	if err == nil {
		t.Fatal("the second connection wrote while the first held the database")
	}
	return err
}

// Some errors say that running the work again is wrong, whatever else they carry: a canceled or expired
// context, a failed assertion, and the two outcomes after which the writes may be applied already. Every one of
// them, joined with every transient code of every dialect and reaching the runner from the callback, from a
// statement, from COMMIT or from a wire batch, ends the transaction after one attempt. Without the sentinel the
// same error is retried to the policy's limit, so the single attempt is the sentinel's doing.
func TestNeverRetriedWhateverCodeTheErrorCarries(t *testing.T) {
	t.Parallel()
	sentinels := []error{
		context.Canceled,
		context.DeadlineExceeded,
		ErrAssertionFailed,
		ErrCommittedResultUnreadable,
		ErrCommitOutcomeUnknown,
	}
	carriers := []error{sqliteBusy(t)}
	for _, state := range []string{"40001", "40P01", "55P03"} {
		carriers = append(carriers, &mockError{msg: "sqlstate " + state, sqlState: state})
	}
	for _, number := range []uint16{1213, 1205, 1020, 9007, 8022} {
		carriers = append(carriers, numberedError(number))
	}

	const retries = 2
	opts := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: retries, BaseDelay: time.Nanosecond, MaxDelay: time.Nanosecond})}
	// each source runs one transaction in which err comes from it, and returns the number of attempts
	sources := []struct {
		name     string
		attempts func(t *testing.T, lane scopeLane, err error) (int, error)
	}{
		{"the callback", func(t *testing.T, lane scopeLane, err error) (n int, got error) {
			db, cache := newWireTxDB(t, &mockDriverConfig{})
			got = lane.inTx(db, cache, opts, func(*TxStmtCache) error { n++; return err })
			return n, got
		}},
		{"a statement", func(t *testing.T, lane scopeLane, err error) (n int, got error) {
			db, cache := newWireTxDB(t, &mockDriverConfig{failExec: err})
			got = lane.inTx(db, cache, opts, func(tc *TxStmtCache) error { n++; return scopeExec(cache, db, tc, EnginePostgres) })
			return n, got
		}},
		{"COMMIT", func(t *testing.T, lane scopeLane, err error) (n int, got error) {
			db, cache := newWireTxDB(t, &mockDriverConfig{failCommit: err})
			got = lane.inTx(db, cache, opts, func(tc *TxStmtCache) error { n++; return scopeExec(cache, db, tc, EnginePostgres) })
			return n, got
		}},
		{"a wire batch", func(t *testing.T, lane scopeLane, err error) (n int, got error) {
			cfg := &mockDriverConfig{enableWireTx: true}
			cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error { return err }
			db, cache := newWireTxDB(t, cfg)
			got = lane.pipelineTx(db, cache, opts, func(p *Pipeline) error { n++; queuePgExec(p); return nil })
			return n, got
		}},
	}
	onEveryLane(t, func(t *testing.T, lane scopeLane) {
		for _, source := range sources {
			t.Run(source.name, func(t *testing.T) {
				t.Parallel()
				for _, carrier := range carriers {
					if n, err := source.attempts(t, lane, carrier); n != retries+1 || !errors.Is(err, carrier) {
						t.Errorf("%v alone: %d attempts, err = %v; want %d", carrier, n, err, retries+1)
					}
					for _, sentinel := range sentinels {
						for _, err := range []error{fmt.Errorf("%w: %w", sentinel, carrier), errors.Join(carrier, sentinel)} {
							n, got := source.attempts(t, lane, err)
							if n != 1 || !errors.Is(got, sentinel) {
								t.Errorf("%q: %d attempts, err = %v; want 1", err, n, got)
							}
							if IsRetryableTxError(err, false) || IsRetryableTxError(err, true) || retryableAttempt(err, false, []error{err}) {
								t.Errorf("%q is classified as retryable", err)
							}
						}
					}
				}
			})
		}
	})
}
