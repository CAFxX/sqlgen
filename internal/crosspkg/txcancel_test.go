package crosspkg_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
	"modernc.org/sqlite"
)

// cancelRunning is what the SQL function cancel_running calls: it cancels the context of the statement that is
// executing it, so the interrupt arrives mid-statement without any timing.
var cancelRunning atomic.Pointer[context.CancelFunc]

func init() {
	sqlite.MustRegisterScalarFunction("cancel_running", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
		(*cancelRunning.Load())()
		return int64(0), nil
	})
}

// slowDB returns a database in which naming an item "slow" cancels the statement and then runs until the
// interrupt arrives (the LIMIT only bounds a broken run).
func slowDB(t *testing.T) *sql.DB {
	t.Helper()
	db := openDB(t)
	if _, err := db.Exec(`CREATE TRIGGER slow BEFORE UPDATE ON items WHEN new.name = 'slow' BEGIN
		SELECT cancel_running();
		SELECT (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 100000000) SELECT count(*) FROM c);
	END`); err != nil {
		t.Fatal(err)
	}
	return db
}

func cancelledByItself(ctx context.Context) context.Context {
	cctx, cancel := context.WithCancel(ctx)
	cancelRunning.Store(&cancel)
	return cctx
}

// SQLite rolls the whole transaction back when it interrupts a write, and the driver reports the context's
// error: nothing may run in autocommit afterwards.
func TestCancelledSQLiteWriteDoomsTheTransaction(t *testing.T) {
	statement := func(ctx context.Context, q *a.Queries) error {
		_, err := q.Touch(cancelledByItself(ctx), "slow", 2)
		return err
	}
	pipeline := func(ctx context.Context, q *a.Queries) error {
		p := q.Pipeline(cancelledByItself(ctx))
		p.Touch("slow", 2)
		return p.Flush()
	}
	for name, tc := range map[string]struct {
		user   bool // a transaction the caller began
		cancel func(ctx context.Context, q *a.Queries) error
	}{
		"InTx statement":          {false, statement},
		"InTx pipeline":           {false, pipeline},
		"user transaction":        {true, statement},
		"user transaction, piped": {true, pipeline},
	} {
		t.Run(name, func(t *testing.T) {
			db := slowDB(t)
			q := a.New(db)
			ctx := context.Background()
			var first, later error
			attempts := 0
			body := func(o *a.Queries) error {
				attempts++
				if _, err := o.Touch(ctx, "before", 1); err != nil {
					return err
				}
				first = tc.cancel(ctx, o) // swallowed
				_, later = o.Touch(ctx, "after", 3)
				return nil
			}
			var err error
			if tc.user {
				tx, berr := db.BeginTx(ctx, nil)
				if berr != nil {
					t.Fatal(berr)
				}
				view := q.WithTx(tx)
				err = body(view)
				_ = view.Close()
				_ = tx.Rollback()
			} else {
				err = q.InTx(ctx, nil, body, quickRetry)
				if !errors.Is(err, runtime.ErrTxRollbackOnly) || !errors.Is(err, context.Canceled) {
					t.Errorf("scope: %v", err)
				}
			}
			if !errors.Is(first, context.Canceled) || !errors.Is(later, runtime.ErrTxAborted) || !errors.Is(later, context.Canceled) || attempts != 1 {
				t.Errorf("cancelled = %v, later = %v after %d attempts, scope = %v", first, later, attempts, err)
			}
			if n1, n3 := nameOf(t, db, 1), nameOf(t, db, 3); n1 != "x" || n3 != "z" {
				t.Errorf("names = %q %q: a statement ran outside the aborted transaction", n1, n3)
			}
		})
	}
}

// A context that ended before the statement reached SQLite took nothing with it.
func TestCancelledBeforeSendingKeepsTheSQLiteTransaction(t *testing.T) {
	db := openDB(t)
	ctx := context.Background()
	gone, cancel := context.WithCancel(ctx)
	cancel()
	err := a.New(db).InTx(ctx, nil, func(o *a.Queries) error {
		if _, err := o.Touch(gone, "never", 2); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled statement: %v", err)
		}
		_, err := o.Touch(ctx, "after", 3)
		return err
	})
	if n := nameOf(t, db, 3); err != nil || n != "after" {
		t.Errorf("scope = %v, name = %q", err, n)
	}
}
