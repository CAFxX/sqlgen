package crosspkg_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
	"modernc.org/sqlite"
)

// cancels holds, for each slow database, the cancel of the context of the statement about to run in it. The
// SQL function cancel_running(n) calls the one of database n, so the interrupt arrives in the middle of the
// statement that is executing it, without any timing.
var (
	cancels  sync.Map // int64 -> context.CancelFunc
	slowDBID atomic.Int64
)

func init() {
	sqlite.MustRegisterScalarFunction("cancel_running", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		cancel, ok := cancels.Load(args[0])
		if !ok {
			return nil, fmt.Errorf("no statement to cancel in database %v", args[0])
		}
		cancel.(context.CancelFunc)()
		return int64(0), nil
	})
}

// slowDB returns a database in which naming an item "slow" cancels the statement and then runs until the
// interrupt arrives (the LIMIT only bounds a broken run), and cancelledByItself, which derives the context
// that such a statement cancels.
func slowDB(t *testing.T) (db *sql.DB, cancelledByItself func(context.Context) context.Context) {
	t.Helper()
	db = openDB(t)
	id := slowDBID.Add(1)
	if _, err := db.Exec(fmt.Sprintf(`CREATE TRIGGER slow BEFORE UPDATE ON items WHEN new.name = 'slow' BEGIN
		SELECT cancel_running(%d);
		SELECT (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 100000000) SELECT count(*) FROM c);
	END`, id)); err != nil {
		t.Fatal(err)
	}
	return db, func(ctx context.Context) context.Context {
		cctx, cancel := context.WithCancel(ctx)
		t.Cleanup(cancel)
		cancels.Store(id, cancel)
		return cctx
	}
}

// SQLite rolls the whole transaction back when it interrupts a write, and the driver reports the context's
// error: nothing may run in autocommit afterwards.
func TestCancelledSQLiteWriteDoomsTheTransaction(t *testing.T) {
	t.Parallel()
	statement := func(cctx context.Context, q *a.Queries) error {
		_, err := q.Touch(cctx, "slow", 2)
		return err
	}
	pipeline := func(cctx context.Context, q *a.Queries) error {
		p := q.Pipeline(cctx)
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
			t.Parallel()
			db, cancelledByItself := slowDB(t)
			q := a.New(db)
			ctx := context.Background()
			var first, later error
			attempts := 0
			body := func(o *a.Queries) error {
				attempts++
				if _, err := o.Touch(ctx, "before", 1); err != nil {
					return err
				}
				first = tc.cancel(cancelledByItself(ctx), o) // swallowed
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
	t.Parallel()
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
