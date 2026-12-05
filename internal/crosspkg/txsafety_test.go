package crosspkg_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/runtime"
)

var quickRetry = runtime.WithTxRetry(runtime.TxRetryPolicy{MaxRetries: 3, BaseDelay: 1, MaxDelay: time.Microsecond})

// A failed pipeline has no results, so in a transaction sqlgen manages it must not leave anything committable:
// every way Flush can fail makes the transaction rollback-only, whether or not something was sent.
func TestFailedPipelineDoomsAManagedTransaction(t *testing.T) {
	t.Parallel()
	errAbort := errors.New("changed my mind")
	type scope struct {
		ctx context.Context
		o   *a.Queries
		cat *b.Queries
	}
	pipe := func(s scope) *a.Pipeline {
		p := s.o.Pipeline(s.ctx)
		p.Touch("partial", 2)
		return p
	}
	for name, fail := range map[string]func(s scope) error{
		"assertion": func(s scope) error {
			p := pipe(s)
			p.Touch("nobody", 99).AssertRows(1)
			return p.Flush()
		},
		"abort": func(s scope) error {
			p := pipe(s)
			p.Abort(errAbort)
			return p.Flush()
		},
		"statement error": func(s scope) error {
			p := pipe(s)
			p.Touch("refused", 3)
			return p.Flush()
		},
		"unresolved value": func(s scope) error {
			p := pipe(s)
			p.SetGrp(p.GetGrp(99).Arg(), 3)
			return p.Flush()
		},
		"build error, nothing sent": func(s scope) error {
			p := pipe(s)
			p.SetGrp(s.o.Pipeline(s.ctx).GetGrp(1).Arg(), 3) // a value of another pipeline
			return p.Flush()
		},
		"Flush on an If arm": func(s scope) (err error) {
			p := pipe(s)
			p.If(p.GetGrp(1).Found(), func(arm *a.Pipeline) { err = arm.Flush() })
			return err // the pipeline itself is never flushed
		},
		"canceled context": func(s scope) error {
			ctx, cancel := context.WithCancel(s.ctx)
			cancel()
			p := s.o.Pipeline(ctx)
			p.Touch("partial", 2)
			return p.Flush()
		},
		"queued after Flush": func(s scope) error {
			p := pipe(s)
			if err := p.Flush(); err != nil {
				return nil
			}
			p.Touch("too late", 3)
			return p.Flush()
		},
		"another package's pipeline": func(s scope) error {
			p := s.cat.Pipeline(s.ctx)
			p.Touch("partial", 2).AssertRows(2)
			return p.Flush()
		},
		"Flush on a WrapPipeline view": func(s scope) error {
			return b.WrapPipeline(pipe(s).Runtime()).Flush() // the owner never flushes
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := openDB(t)
			if _, err := db.Exec(`CREATE TRIGGER refuse BEFORE UPDATE ON items WHEN new.name = 'refused'
				BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
				t.Fatal(err)
			}
			qa, qb := a.New(db), b.New(db)
			ctx := context.Background()
			var first, later error
			attempts := 0
			err := qa.InTx(ctx, nil, func(o *a.Queries) error {
				attempts++
				cat := qb.WithTx(o.Tx())
				defer cat.Close()
				if _, err := o.Touch(ctx, "outer", 1); err != nil {
					return err
				}
				first = fail(scope{ctx, o, cat}) // swallowed
				_, later = cat.Touch(ctx, "later", 3)
				return nil
			}, quickRetry)
			if first == nil || !errors.Is(later, runtime.ErrTxRollbackOnly) || errors.Is(later, runtime.ErrTxAborted) || !errors.Is(later, first) {
				t.Errorf("first = %v, later statement = %v: want it refused, wrapping the first cause", first, later)
			}
			if !errors.Is(err, runtime.ErrTxRollbackOnly) || !errors.Is(err, first) || attempts != 1 {
				t.Errorf("scope: err = %v after %d attempts, want one that wraps %v", err, attempts, first)
			}
			if n1, n2, n3 := nameOf(t, db, 1), nameOf(t, db, 2), nameOf(t, db, 3); n1 != "x" || n2 != "y" || n3 != "z" {
				t.Errorf("names = %q %q %q: a rollback-only transaction committed", n1, n2, n3)
			}
		})
	}
}

// A transaction the caller began is the caller's to commit: a failed pipeline in it leaves it usable.
func TestFailedPipelineLeavesAUserTransactionUsable(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	q := a.New(db).WithTx(tx)
	defer q.Close()
	p := q.Pipeline(ctx)
	p.Touch("partial", 2)
	p.Touch("nobody", 99).AssertRows(1)
	if err := p.Flush(); !errors.Is(err, runtime.ErrAssertionFailed) {
		t.Fatalf("flush: %v", err)
	}
	if _, err := q.Touch(ctx, "later", 3); err != nil {
		t.Fatalf("the transaction is the caller's: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n2, n3 := nameOf(t, db, 2), nameOf(t, db, 3); n2 != "partial" || n3 != "later" {
		t.Errorf("names = %q %q", n2, n3)
	}
}

// An application error is never retried, whatever it looks like: *url.Error is a net.Error, a decoder returns
// io.EOF, and a message may quote a database's. Re-running the closure would repeat its external effects.
func TestApplicationErrorsAreNotRetried(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	q := a.New(db)
	ctx := context.Background()
	for name, app := range map[string]error{
		"url error":    &url.Error{Op: "Post", URL: "http://provider.invalid", Err: io.EOF},
		"EOF":          io.EOF,
		"database-ish": errors.New("provider: lock wait timeout exceeded"),
	} {
		attempts := 0
		err := q.InTx(ctx, nil, func(*a.Queries) error { attempts++; return app }, quickRetry)
		if !errors.Is(err, app) || attempts != 1 {
			t.Errorf("InTx, %s: err = %v after %d attempts, want 1", name, err, attempts)
		}
		attempts = 0
		err = q.PipelineTx(ctx, nil, func(*a.Pipeline) error { attempts++; return app }, quickRetry)
		if !errors.Is(err, app) || attempts != 1 {
			t.Errorf("PipelineTx callback, %s: err = %v after %d attempts, want 1", name, err, attempts)
		}
		attempts = 0
		err = q.PipelineTx(ctx, nil, func(p *a.Pipeline) error { attempts++; p.Abort(app); return nil }, quickRetry)
		if !errors.Is(err, app) || attempts != 1 {
			t.Errorf("PipelineTx Abort, %s: err = %v after %d attempts, want 1", name, err, attempts)
		}
	}
}

// A nested InTx or PipelineTx that fails, by an error, a failed assertion or a panic that is recovered, is
// rolled back to its savepoint: the transaction around it goes on and commits, without anything the failed one
// did.
func TestFailedNestedTransactionIsUndone(t *testing.T) {
	t.Parallel()
	errInner, errAbort := errors.New("inner failed"), errors.New("changed my mind")
	for name, c := range map[string]struct {
		want  error // what the error of the nested transaction matches
		inner func(ctx context.Context, o *a.Queries, cat *b.Queries) error
	}{
		"InTx error": {errInner, func(ctx context.Context, _ *a.Queries, cat *b.Queries) error {
			return cat.InTx(ctx, nil, func(c *b.Queries) error {
				if _, err := c.Touch(ctx, "partial", 2); err != nil {
					return err
				}
				return errInner
			})
		}},
		"InTx panic": {errInner, func(ctx context.Context, o *a.Queries, _ *b.Queries) (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = r.(error)
				}
			}()
			return o.InTx(ctx, nil, func(c *a.Queries) error {
				if _, err := c.Touch(ctx, "partial", 2); err != nil {
					return err
				}
				panic(errInner)
			})
		}},
		"InTx that swallows a failed pipeline": {errAbort, func(ctx context.Context, o *a.Queries, _ *b.Queries) error {
			err := o.InTx(ctx, nil, func(c *a.Queries) error {
				if _, err := c.Touch(ctx, "partial", 2); err != nil {
					return err
				}
				p := c.Pipeline(ctx)
				p.Abort(errAbort)
				_ = p.Flush()
				return nil
			})
			if !errors.As(err, new(*runtime.TxFailedError)) {
				return fmt.Errorf("not a *runtime.TxFailedError: %v", err) // %v: it must not pass for the cause
			}
			return err
		}},
		"PipelineTx assertion": {runtime.ErrAssertionFailed, func(ctx context.Context, o *a.Queries, _ *b.Queries) error {
			return o.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
				p.Touch("partial", 2)
				p.Touch("nobody", 99).AssertRows(1)
				return nil
			})
		}},
		"PipelineTx callback error": {errInner, func(ctx context.Context, o *a.Queries, _ *b.Queries) error {
			return o.PipelineTx(ctx, nil, func(*a.Pipeline) error { return errInner })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := openDB(t)
			qa, qb := a.New(db), b.New(db)
			ctx := context.Background()
			var first error
			attempts := 0
			err := qa.InTx(ctx, nil, func(o *a.Queries) error {
				attempts++
				cat := qb.WithTx(o.Tx())
				defer cat.Close()
				if _, err := o.Touch(ctx, "outer", 1); err != nil {
					return err
				}
				first = c.inner(ctx, o, cat) // swallowed
				_, err := cat.Touch(ctx, "later", 3)
				return err
			}, quickRetry)
			if !errors.Is(first, c.want) || errors.Is(first, runtime.ErrTxAborted) || err != nil || attempts != 1 {
				t.Errorf("nested: %v, want %v; outer: %v after %d attempts", first, c.want, err, attempts)
			}
			if n1, n2, n3 := nameOf(t, db, 1), nameOf(t, db, 2), nameOf(t, db, 3); n1 != "outer" || n2 != "y" || n3 != "z-blater" {
				t.Errorf("names = %q %q %q, want the nested transaction's write undone and the rest committed", n1, n2, n3)
			}
		})
	}
}

// SQLite rolls the whole transaction back on some errors (here RAISE(ROLLBACK)); what runs afterwards runs in
// autocommit. A scope that saw such an error is dead, whether or not the callback returns it, also when the
// statement ran in a nested transaction: no savepoint is left to roll back to.
func TestServerAbortedTransactionIsNotUsedAgain(t *testing.T) {
	t.Parallel()
	boom := func(t *testing.T) *sql.DB {
		db := openDB(t)
		if _, err := db.Exec(`CREATE TRIGGER boom BEFORE UPDATE ON items WHEN new.name = 'boom'
			BEGIN SELECT RAISE(ROLLBACK, 'boom'); END`); err != nil {
			t.Fatal(err)
		}
		return db
	}
	for name, fail := range map[string]func(ctx context.Context, o *a.Queries) error{
		"plain statement": func(ctx context.Context, o *a.Queries) error {
			_, err := o.Touch(ctx, "boom", 2)
			return err
		},
		"pipeline in the scope": func(ctx context.Context, o *a.Queries) error {
			p := o.Pipeline(ctx)
			p.Touch("boom", 2)
			return p.Flush()
		},
	} {
		for _, nested := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, nested %t", name, nested), func(t *testing.T) {
				t.Parallel()
				db := boom(t)
				q := a.New(db)
				ctx := context.Background()
				var first, later error
				err := q.InTx(ctx, nil, func(o *a.Queries) error {
					if _, err := o.Touch(ctx, "before", 1); err != nil {
						return err
					}
					if !nested {
						first = fail(ctx, o) // swallowed
					} else {
						nestedErr := o.InTx(ctx, nil, func(n *a.Queries) error {
							first = fail(ctx, n) // swallowed: InTx of the nested transaction says it all the same
							return nil
						})
						if !errors.Is(nestedErr, runtime.ErrTxAborted) || !errors.Is(nestedErr, first) {
							t.Errorf("nested InTx = %v, want the abort, wrapping %v", nestedErr, first)
						}
					}
					_, later = o.Touch(ctx, "after", 3)
					return nil
				}, quickRetry)
				if first == nil || !errors.Is(later, runtime.ErrTxAborted) || !errors.Is(later, first) {
					t.Errorf("first = %v, later statement = %v: want it refused, wrapping the first cause", first, later)
				}
				if !errors.Is(err, runtime.ErrTxAborted) || !errors.Is(err, first) {
					t.Errorf("scope: err = %v, want one that wraps %v", err, first)
				}
				if n1, n3 := nameOf(t, db, 1), nameOf(t, db, 3); n1 != "x" || n3 != "z" {
					t.Errorf("names = %q %q: a statement ran outside the aborted transaction", n1, n3)
				}
			})
		}
	}
}

// sqliteCode is the primary SQLite result code of err, 0 when it has none.
func sqliteCode(err error) int {
	var e interface{ Code() int }
	if !errors.As(err, &e) {
		return 0
	}
	return e.Code() & 0xFF
}

// SQLITE_BUSY undoes the statement and leaves the transaction open: swallowed, the scope goes on and commits;
// returned, it is retried.
func TestSQLiteBusyStatementKeepsTheTransaction(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "busy.db")
	open := func() *sql.DB {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db, other := open(), open()
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, name TEXT NOT NULL);
		INSERT INTO items VALUES (1, 1, 'x')`); err != nil {
		t.Fatal(err)
	}
	q := a.New(db)
	ctx := context.Background()
	lock := func() (unlock func()) {
		conn, err := other.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			t.Fatal(err)
		}
		return func() {
			if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
				t.Fatal(err)
			}
			_ = conn.Close()
		}
	}
	for _, returned := range []bool{false, true} {
		attempts := 0
		var busy error
		err := q.InTx(ctx, nil, func(o *a.Queries) error {
			attempts++
			if attempts > 1 {
				_, err := o.Touch(ctx, "retried", 1)
				return err
			}
			unlock := lock()
			_, busy = o.Touch(ctx, "blocked", 1)
			unlock()
			if returned {
				return busy
			}
			_, err := o.Touch(ctx, "went on", 1)
			return err
		}, quickRetry)
		want, wantAttempts := "went on", 1
		if returned {
			want, wantAttempts = "retried", 2
		}
		if sqliteCode(busy) != 5 /* SQLITE_BUSY */ || err != nil || attempts != wantAttempts || nameOf(t, db, 1) != want {
			t.Errorf("returned %v: busy = %v, scope = %v after %d attempts, name %q", returned, busy, err, attempts, nameOf(t, db, 1))
		}
	}
}
