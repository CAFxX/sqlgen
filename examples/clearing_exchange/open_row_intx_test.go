package clearing_exchange

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	stdruntime "runtime"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// held is a database whose one statement waits until released: for the server to answer it, or, atRow, for the
// row of the answer, which the server is then still sending.
type held struct {
	atRow            bool
	entered, release chan struct{}
	commits          atomic.Int64
	sent             bool
}

func (d *held) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *held) Driver() driver.Driver                        { return nil }
func (d *held) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("no prepare") }
func (d *held) Close() error                                 { return nil }
func (d *held) Begin() (driver.Tx, error)                    { return d, nil }
func (d *held) Commit() error                                { d.commits.Add(1); return nil }
func (d *held) Rollback() error                              { return nil }
func (d *held) Columns() []string                            { return []string{"collateral_cents"} }

func (d *held) wait() {
	close(d.entered)
	<-d.release
}

func (d *held) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if !d.atRow {
		d.wait()
	}
	return d, nil
}

func (d *held) Next(dest []driver.Value) error {
	if !d.atRow || d.sent {
		return io.EOF
	}
	d.sent = true
	d.wait()
	dest[0] = int64(1)
	return nil
}

// The rows of a statement are read behind its admission into the transaction: an InTx whose callback returns
// while a goroutine it did not wait for is still running such a statement, or reading its result, rolls back.
func TestInTxNeverCommitsWhileRowsAreOwed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	single := func(q *Queries) { _, _ = q.GetAccountCollateralCents(ctx, 1, 1) }
	seq := func(q *Queries) {
		for _, err := range q.ListOpenOrdersForSymbolSeq(ctx, "X", "buy", 10) {
			_ = err
		}
	}
	for name, c := range map[string]struct {
		atRow bool
		run   func(*Queries) // whose outcome the rollback may change: any will do
	}{
		"single row, being read":    {true, single},
		"single row, not yet there": {false, single},
		"Seq, not yet there":        {false, seq},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := &held{atRow: c.atRow, entered: make(chan struct{}), release: make(chan struct{})}
			db := sql.OpenDB(d)
			t.Cleanup(func() { _ = db.Close() })
			q := New(db, runtime.WithPrepared(false))
			t.Cleanup(func() { _ = q.Close() })

			var view *Queries
			done := make(chan struct{})
			closed := make(chan struct{})
			go func() { // releases the statement once the transaction admits nothing more
				defer close(d.release)
				<-closed
				// a nested InTx cannot start while the rows are read either: that refusal is not the end
				for !errors.Is(view.InTx(ctx, nil, func(*Queries) error { return nil }), sql.ErrTxDone) {
					stdruntime.Gosched()
				}
			}()
			err := q.InTx(ctx, nil, func(tq *Queries) error {
				view = tq
				go func() {
					defer close(done)
					c.run(tq)
				}()
				<-d.entered
				close(closed)
				return nil
			})
			<-done
			if !errors.Is(err, runtime.ErrTxRollbackOnly) || d.commits.Load() != 0 {
				t.Fatalf("InTx: %v, %d commits", err, d.commits.Load())
			}
		})
	}
}
