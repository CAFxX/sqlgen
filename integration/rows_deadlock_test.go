package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/integration/myq"
	"github.com/CAFxX/sqlgen/runtime"
)

// InnoDB takes the locks of a locking read (under SERIALIZABLE, every read) while it sends the rows, so a
// deadlock can end the whole transaction behind rows the client already has. A COMMIT that follows succeeds and
// commits nothing: InTx must not send it, however the callback treats the rows or the error.

// The rows of the read are wide, so that the server sends the first ones long before it reaches the last, which
// another, much heavier, transaction holds: that one then asks for the first, and InnoDB picks the reader's as
// the victim. No timing is involved: each step waits for an answer of the server.
const (
	deadlockRows   = 40
	deadlockMarker = 2000 // the row the reader's transaction writes before it reads
)

type deadlock struct {
	db    *sql.DB
	other *sql.Tx
	ids   []int64
}

func newDeadlock(t *testing.T, db *sql.DB, firstOrg string) *deadlock {
	t.Helper()
	ctx := ctxT(t)
	mustExec(t, db, fmt.Sprintf("DELETE FROM sg_items WHERE id <= %d OR id = %d", deadlockRows, deadlockMarker))
	mustExec(t, db, "UPDATE sg_weight SET score = 0")
	d := &deadlock{db: db}
	rows := make([]string, 0, deadlockRows)
	for id := 1; id <= deadlockRows; id++ {
		org := "1"
		if id == 1 {
			org = firstOrg
		}
		rows = append(rows, fmt.Sprintf("(%d, %s, REPEAT('n', 2000), 0, 'new')", id, org))
		d.ids = append(d.ids, int64(id))
	}
	mustExec(t, db, "INSERT INTO sg_items (id, org_id, name, score, status) VALUES "+strings.Join(rows, ", "))
	mustExec(t, db, "ANALYZE TABLE sg_items") // the plan of the read of the first run is that of the others
	other, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Rollback() })
	d.other = other
	for _, q := range []string{
		"UPDATE sg_weight SET score = score + 1", // weight: the victim is the other one
		fmt.Sprintf("SELECT id FROM sg_items WHERE id = %d FOR UPDATE", deadlockRows),
	} {
		if _, err := other.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

// close makes the other transaction ask for the first row, which the reader holds, and returns once it has it:
// the server has then rolled the reader's transaction back.
func (d *deadlock) close(ctx context.Context) error {
	_, err := d.other.ExecContext(ctx, "SELECT id FROM sg_items WHERE id = 1 FOR UPDATE")
	if err != nil {
		return fmt.Errorf("the other transaction was the victim: %w", err)
	}
	return nil
}

func TestRealEngineDeadlockWhileRowsAreRead(t *testing.T) {
	t.Parallel()
	forEachServer(t, func(t *testing.T, e engine) {
		if e.family != famMySQL && e.family != famMariaDB {
			t.Skip("only InnoDB rolls a transaction back and then accepts its COMMIT (TiDB picks the victim by arrival order, which cannot be forced)")
		}
		e, db := fork(t, e)
		mustExec(t, db, "CREATE TABLE sg_items (id BIGINT PRIMARY KEY, org_id BIGINT NULL, name VARCHAR(2000) NOT NULL, score BIGINT NOT NULL, status VARCHAR(16) NOT NULL)")
		mustExec(t, db, "CREATE TABLE sg_weight (id BIGINT PRIMARY KEY, score BIGINT NOT NULL)")
		var sb strings.Builder
		sb.WriteString("INSERT INTO sg_weight (id, score) VALUES (1, 0)")
		for id := 2; id <= 200; id++ {
			fmt.Fprintf(&sb, ", (%d, 0)", id)
		}
		mustExec(t, db, sb.String())
		// rows no read asks for, so that those it does are never most of the table: a range of the primary key
		sb.Reset()
		sb.WriteString("INSERT INTO sg_items (id, org_id, name, score, status) VALUES (100, 1, 'f', 0, 'new')")
		for id := 101; id < 600; id++ {
			fmt.Fprintf(&sb, ", (%d, 1, 'f', 0, 'new')", id)
		}
		mustExec(t, db, sb.String())
		q := myq.New(db)
		t.Cleanup(func() { _ = q.Close() })

		// run reads in a transaction that has written the marker row, and reports what InTx said, and whether the
		// row is there.
		run := func(t *testing.T, firstOrg string, read func(ctx context.Context, tq *myq.Queries, d *deadlock) error) (error, bool) {
			t.Helper()
			ctx := ctxT(t)
			d := newDeadlock(t, db, firstOrg)
			err := q.InTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable}, func(tq *myq.Queries) error {
				if _, err := tq.InsertItem(ctx, deadlockMarker, 1, "marker", 0, "new"); err != nil {
					return err
				}
				return read(ctx, tq, d)
			})
			if rerr := d.other.Rollback(); rerr != nil {
				t.Fatal(rerr)
			}
			var n int
			if serr := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sg_items WHERE id = ?", deadlockMarker).Scan(&n); serr != nil {
				t.Fatal(serr)
			}
			return err, n == 1
		}
		mustBeRolledBack := func(t *testing.T, err error, kept bool) {
			t.Helper()
			if kept {
				t.Fatalf("the deadlock victim's write is there (InTx: %v): the scenario did not happen", err)
			}
			if !errors.Is(err, runtime.ErrTxRollbackOnly) {
				t.Fatalf("InTx = %v after the server rolled the transaction back: it reports writes that are lost", err)
			}
		}

		t.Run("rows still open when the callback returns", func(t *testing.T) {
			var stop func()
			err, kept := run(t, "1", func(ctx context.Context, tq *myq.Queries, d *deadlock) error {
				next, s := iter.Pull2(tq.ItemsByIDsSeq(ctx, d.ids))
				stop = s
				if _, err, ok := next(); !ok || err != nil {
					return fmt.Errorf("first row: %v, %w", ok, err)
				}
				return d.close(ctx)
			})
			stop()
			mustBeRolledBack(t, err, kept)
		})
		t.Run("rows read to the end, error ignored", func(t *testing.T) {
			err, kept := run(t, "1", func(ctx context.Context, tq *myq.Queries, d *deadlock) error {
				var last error
				n := 0
				for _, err := range tq.ItemsByIDsSeq(ctx, d.ids) {
					if n++; n == 1 {
						if cerr := d.close(ctx); cerr != nil {
							return cerr
						}
					}
					last = err
				}
				if last == nil {
					return errors.New("the read did not fail")
				}
				return nil
			})
			mustBeRolledBack(t, err, kept)
		})
		t.Run("loop left early", func(t *testing.T) {
			err, kept := run(t, "1", func(ctx context.Context, tq *myq.Queries, d *deadlock) error {
				for _, err := range tq.ItemsByIDsSeq(ctx, d.ids) {
					if err != nil {
						return err
					}
					return d.close(ctx) // leaves the loop: the rest of the answer is drained
				}
				return errors.New("no row")
			})
			mustBeRolledBack(t, err, kept)
		})
		// A :one read of several rows, the first of which cannot be scanned: database/sql drains the others without
		// a look at what that says. The reader holds the first row before the other transaction asks for it, so
		// the deadlock closes while the generated method runs, whichever of the two waits first.
		t.Run("single row that cannot be scanned, error ignored", func(t *testing.T) {
			err, kept := run(t, "NULL", func(ctx context.Context, tq *myq.Queries, d *deadlock) error {
				if _, err := tq.Tx().ExecContext(ctx, "SELECT id FROM sg_items WHERE id = 1"); err != nil {
					return err
				}
				closed := make(chan error, 1)
				go func() { closed <- d.close(ctx) }()
				_, serr := tq.GetItemByName(ctx, strings.Repeat("n", 2000))
				if cerr := <-closed; cerr != nil {
					return cerr
				}
				if serr == nil || !strings.HasPrefix(serr.Error(), "sql: Scan error") {
					return fmt.Errorf("the read failed with %v, want a scan error", serr)
				}
				return nil
			})
			mustBeRolledBack(t, err, kept)
		})
	})
}
