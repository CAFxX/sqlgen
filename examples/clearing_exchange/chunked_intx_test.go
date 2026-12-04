package clearing_exchange

import (
	"context"
	"database/sql"
	"errors"
	"iter"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// A statement sqlgen runs as several (chunks, a Stream) that is still under way when the InTx callback returns
// could be committed in part: the transaction is rolled back instead, at once (it is not waited for), and the
// rest of the statement is refused. One that ended inside the callback commits.
func TestInTxNeverCommitsPartOfAChunkedStatement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	order := func(i int) OrderSubmission {
		return OrderSubmission{FirmID: 1, AccountID: 1, Symbol: "X", Side: "buy", Status: "open", ClientOrderID: strconv.Itoa(i)}
	}
	orders := []OrderSubmission{order(1), order(2), order(3)}

	type op struct {
		name   string
		table  string
		stream bool
		// start runs the operation on q until its first statement ran, and returns what finishes it.
		start func(t *testing.T, q *Queries) (finish func() error)
	}
	// held is an iterator over the three items that stops after the first one, which is a chunk of its own, until
	// released.
	holding := func() (seq func(yield func(int) bool), held, release chan struct{}) {
		held, release = make(chan struct{}), make(chan struct{})
		return func(yield func(int) bool) {
			if !yield(1) {
				return
			}
			close(held)
			<-release
			_ = yield(2) && yield(3)
		}, held, release
	}
	settlements := func(t *testing.T, q *Queries) func() error {
		ids, held, release := holding()
		done := make(chan error, 1)
		go func() {
			_, err := q.ApplyMarginSettlementsStream(ctx, func(yield func(MarginSettlement, error) bool) {
				ids(func(i int) bool {
					return yield(MarginSettlement{FirmID: 1, AccountID: int64(i), Status: "active"}, nil)
				})
			})
			done <- err
		}()
		<-held
		return func() error { close(release); return <-done }
	}
	ingestStream := func(t *testing.T, q *Queries) func() error {
		ids, held, release := holding()
		done := make(chan error, 1)
		go func() {
			_, err := q.IngestOrdersStream(ctx, func(yield func(OrderSubmission, error) bool) {
				ids(func(i int) bool { return yield(order(i), nil) })
			}, 1)
			done <- err
		}()
		<-held
		return func() error { close(release); return <-done }
	}
	// pulled reads one row of a chunked INSERT ... RETURNING and does not stop the iterator.
	pulled := func(t *testing.T, q *Queries) func() error {
		next, stop := iter.Pull2(q.IngestOrdersSeq(ctx, orders, 1))
		if _, err, ok := next(); !ok || err != nil {
			t.Errorf("first row: %v, %v", ok, err)
		}
		return func() error {
			defer stop()
			for {
				if _, err, ok := next(); !ok || err != nil {
					return err
				}
			}
		}
	}
	// reading writes the orders, then reads one of them back with an iterator it does not stop: the rows of a
	// single statement, which are read behind its admission into the transaction.
	reading := func(t *testing.T, q *Queries) func() error {
		if _, err := q.IngestOrders(ctx, orders, 1); err != nil {
			t.Errorf("ingest: %v", err)
		}
		next, stop := iter.Pull2(q.ListOpenOrdersForSymbolSeq(ctx, "X", "buy", 10))
		if _, err, ok := next(); !ok || err != nil {
			t.Errorf("first row: %v, %v", ok, err)
		}
		return func() error {
			defer stop()
			for {
				if _, err, ok := next(); !ok || err != nil {
					return err
				}
			}
		}
	}
	ops := []op{
		{"an exec Stream", "margin_accounts", true, settlements},
		{"a many Stream", "orders", true, ingestStream},
		{"a chunked Seq", "orders", false, pulled},
		{"a Seq of one statement", "orders", false, reading},
	}
	lanes := map[string]func(db *sql.DB, q *Queries, body func(*Queries) error) error{
		"generated InTx": func(_ *sql.DB, q *Queries, body func(*Queries) error) error { return q.InTx(ctx, nil, body) },
		"handle InTx": func(db *sql.DB, q *Queries, body func(*Queries) error) error {
			d := runtime.Open(db)
			defer func() { _ = d.Close() }()
			return d.InTx(ctx, func(tx *runtime.Tx) error {
				view := q.WithTx(tx.SQL())
				defer func() { _ = view.Close() }()
				return body(view)
			})
		},
	}
	for lane, inTx := range lanes {
		for _, o := range ops {
			for _, inside := range []bool{false, true} {
				name := lane + ", " + o.name + ", still under way"
				if inside {
					name = lane + ", " + o.name + ", finished inside"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "chunked.db"))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = db.Close() })
					if _, err := db.ExecContext(ctx, SchemaDDL); err != nil {
						t.Fatal(err)
					}
					q := New(db, runtime.WithMaxBatchParams(1)) // one row per statement
					t.Cleanup(func() { _ = q.Close() })
					var finish func() error
					err = inTx(db, q, func(q *Queries) error {
						finish = o.start(t, q)
						if inside {
							return finish()
						}
						return nil
					})
					want := 0
					if inside {
						if err != nil {
							t.Fatalf("InTx: %v", err)
						}
						want = 3
					} else {
						if !errors.Is(err, runtime.ErrTxRollbackOnly) || !errors.Is(err, sql.ErrTxDone) {
							t.Errorf("InTx: %v", err)
						}
						// the next statement is refused; rows still being read are closed by the rollback first
						if ferr := finish(); ferr == nil || o.stream && !errors.Is(ferr, sql.ErrTxDone) {
							t.Errorf("the rest of the operation: %v", ferr)
						}
					}
					var n int
					if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+o.table).Scan(&n); err != nil || n != want {
						t.Fatalf("%d rows, want %d (%v)", n, want, err)
					}
				})
			}
		}
	}
}
