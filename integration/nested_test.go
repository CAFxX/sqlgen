package integration

// Nested transactions on real engines: what a savepoint undoes there, which failures it cannot undo (a
// serialization failure, a deadlock, a canceled statement), and what the savepoints cost over the wire drivers.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// nestedFixture is a table of a test's own with rows 1 to 4, and the statements on it, registered as
// generated code registers them.
type nestedFixture struct {
	e             engine
	table         string
	insert, touch *rt.QueryDescriptor
}

func newNestedFixture(t *testing.T, e engine, db *sql.DB) nestedFixture {
	t.Helper()
	f := nestedFixture{e: e, table: makeTable(t, db, "sg_nested", "CREATE TABLE %s (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)")}
	kind, ph := rt.EnginePostgres, "$1"
	switch e.family {
	case famMySQL, famTiDB:
		kind, ph = rt.EngineMySQL, "?"
	case famMariaDB:
		kind, ph = rt.EngineMariaDB, "?"
	case famCockroach:
		kind = rt.EngineCockroachDB
	}
	register := func(name string, verb rt.StmtVerb, before, after string) *rt.QueryDescriptor {
		return rt.RegisterDescriptor(kind, &rt.QueryDescriptor{
			Name: name, StmtVerb: verb, StaticSQL: before + ph + after, Segments: []string{before, after}, Slots: []rt.Slot{{Kind: rt.SlotScalar}},
		})
	}
	f.insert = register("Insert", rt.VerbInsert, "INSERT INTO "+f.table+" (id, n) VALUES (", ", 0)")
	f.touch = register("Touch", rt.VerbUpdate, "UPDATE "+f.table+" SET n = n + 1 WHERE id = ", "")
	mustExec(t, db, "INSERT INTO "+f.table+" (id, n) VALUES (1, 0), (2, 0), (3, 0), (4, 0)")
	return f
}

// run is one Run of tx: desc once per id, each asserted to write its row.
func (f nestedFixture) run(ctx context.Context, tx *runtime.Tx, desc *rt.QueryDescriptor, ids ...int) error {
	return tx.Run(ctx, func(p *runtime.Pipeline) {
		rp := (*rt.Pipeline)(p)
		for _, id := range ids {
			args := rt.AcquireArgsCap(1)
			*args = append(*args, id)
			rp.QueueExec(desc.StmtID, desc, rt.RenderInput{}, rt.MakeVariantKey(desc.StmtID, 0, 0, 0), rp.Slot(desc.StmtID), args, nil).AssertRows(1)
		}
	})
}

// direct is desc as a single statement of tx, as a generated method runs it.
func (f nestedFixture) direct(ctx context.Context, tx *runtime.Tx, desc *rt.QueryDescriptor, id int) error {
	in := rt.TargetOf(tx)
	_, err := in.Cache.Exec(ctx, in.DB, in.TxCache, true, rt.MakeVariantKey(desc.StmtID, 0, 0, 0), desc.StmtID, 0, 0, nil, f.e.dialect, desc, &rt.RenderInput{}, id)
	return err
}

// ids returns the ids of the table's rows from lo up to hi.
func (f nestedFixture) ids(t *testing.T, db *sql.DB, lo, hi int) (ids []int) {
	t.Helper()
	rows, err := db.Query(fmt.Sprintf("SELECT id FROM %s WHERE id BETWEEN %d AND %d ORDER BY id", f.table, lo, hi))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

// undone runs in tx every way a nested transaction fails without taking tx with it, and leaves the rows
// base+1, base+5, base+6 and base+7.
func (f nestedFixture) undone(ctx context.Context, t *testing.T, tx *runtime.Tx, base int) error {
	t.Helper()
	failedAlone := func(what string, err error) {
		t.Helper()
		if err == nil || errors.Is(err, runtime.ErrTxAborted) {
			t.Errorf("%s: %v, want a failure of the nested transaction only", what, err)
		}
	}
	if err := f.run(ctx, tx, f.insert, base+1); err != nil {
		return err
	}
	failedAlone("a unique violation", tx.InTx(ctx, func(in *runtime.Tx) error {
		if err := f.direct(ctx, in, f.insert, base+2); err != nil {
			t.Errorf("the insert ahead of it: %v", err)
		}
		return f.direct(ctx, in, f.insert, base+1)
	}))
	func() {
		defer func() {
			if r := recover(); r != "changed my mind" {
				t.Errorf("recovered %v", r)
			}
		}()
		_ = tx.InTx(ctx, func(in *runtime.Tx) error {
			if err := f.run(ctx, in, f.insert, base+3); err != nil {
				t.Errorf("the insert ahead of the panic: %v", err)
			}
			panic("changed my mind")
		})
	}()
	var failed *runtime.TxFailedError
	err := tx.InTx(ctx, func(in *runtime.Tx) error {
		_ = f.run(ctx, in, f.insert, base+4, base+1) // swallowed
		return nil
	})
	if !errors.As(err, &failed) || failed.Aborted {
		t.Errorf("a swallowed failure: %v", err)
	}
	if err := tx.InTx(ctx, func(mid *runtime.Tx) error {
		if err := f.run(ctx, mid, f.insert, base+5); err != nil {
			return err
		}
		failedAlone("nested twice", mid.InTx(ctx, func(in *runtime.Tx) error { return f.direct(ctx, in, f.insert, base+1) }))
		return f.direct(ctx, mid, f.insert, base+6)
	}); err != nil {
		return err
	}
	if err := tx.InTx(ctx, func(in *runtime.Tx) error { return f.run(ctx, in, f.touch, base+99) }); !errors.Is(err, runtime.ErrAssertionFailed) {
		t.Errorf("a failed assertion: %v", err)
	}
	return f.run(ctx, tx, f.insert, base+7)
}

// canceled cancels a statement of a nested transaction while it waits for a row lock: the drivers close the
// connection, so the whole transaction is lost, and no retry is asked for.
func (f nestedFixture) canceled(t *testing.T, admin *sql.DB, d *runtime.DB, row, base int) {
	t.Helper()
	ctx := ctxT(t)
	holder, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET n = n + 1 WHERE id = %d", f.table, row)); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	err = d.InTx(ctx, func(tx *runtime.Tx) error {
		attempts++
		if err := f.run(ctx, tx, f.insert, base+1); err != nil {
			return err
		}
		wait := func() { waitBlocked(t, f.e, admin, holder, f.table) }
		if f.e.isMySQL() {
			var id int64
			if err := tx.SQL().QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
				return err
			}
			wait = func() {
				// a statement with arguments shows as an execution, not as a query
				eventually(t, "the blocked update runs", func() bool {
					var n int
					err := admin.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE id = ? AND command <> 'Sleep' AND info LIKE ?", id, "%"+f.table+"%").Scan(&n)
					return err != nil || n > 0
				})
			}
		}
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		waited := make(chan struct{})
		go func() {
			defer close(waited)
			defer cancel()
			wait()
		}()
		err := tx.InTx(cctx, func(in *runtime.Tx) error { return f.run(cctx, in, f.touch, row) })
		<-waited
		if !errors.Is(err, runtime.ErrTxAborted) || !errors.Is(err, context.Canceled) {
			t.Errorf("the canceled nested transaction: %v", err)
		}
		if err := f.run(ctx, tx, f.insert, base+2); !errors.Is(err, runtime.ErrTxAborted) {
			t.Errorf("the transaction around it: %v", err)
		}
		return nil
	}, scopeRetry)
	if !errors.Is(err, runtime.ErrTxAborted) || errors.Is(err, runtime.ErrCommitOutcomeUnknown) || attempts != 1 {
		t.Errorf("InTx: %v after %d attempts", err, attempts)
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := f.ids(t, admin, base, base+9); got != nil {
		t.Errorf("rows %v of a lost transaction", got)
	}
}

// serialization makes the nested transaction of a first attempt run into a serialization failure: the savepoint
// cannot undo it (PostgreSQL and YugabyteDB would even commit behind it), so only the outermost InTx runs the
// transaction again.
func (f nestedFixture) serialization(t *testing.T, admin *sql.DB, d *runtime.DB, base int) {
	t.Helper()
	ctx := ctxT(t)
	attempts := 0
	err := d.InTx(ctx, func(tx *runtime.Tx) error {
		attempts++
		var n int
		if err := tx.SQL().QueryRowContext(ctx, "SELECT n FROM "+f.table+" WHERE id = 2").Scan(&n); err != nil {
			return err
		}
		if attempts == 1 {
			if _, err := admin.ExecContext(ctx, "UPDATE "+f.table+" SET n = n + 1 WHERE id = 2"); err != nil {
				return err
			}
		}
		err := tx.InTx(ctx, func(in *runtime.Tx) error {
			if err := f.run(ctx, in, f.insert, base+attempts); err != nil {
				return err
			}
			return f.direct(ctx, in, f.touch, 2)
		})
		if attempts == 1 {
			if !errors.Is(err, runtime.ErrTxAborted) {
				t.Errorf("the conflicting nested transaction: %v", err)
			}
			if serr := f.run(ctx, tx, f.insert, base+8); !errors.Is(serr, runtime.ErrTxAborted) {
				t.Errorf("the transaction around it: %v", serr)
			}
		}
		return err
	}, runtime.Isolation(sql.LevelRepeatableRead), scopeRetry)
	if got := f.ids(t, admin, base, base+9); err != nil || attempts != 2 || !slices.Equal(got, []int{base + 2}) {
		t.Errorf("InTx: %v after %d attempts, rows %v", err, attempts, got)
	}
}

// nestedUses are the ways to write two rows, ids[0] and ids[1], through nested transactions, with the network
// round trips each costs on pgxwire and on mysqlwire once warm.
var nestedUses = []struct {
	name             string
	pgTrips, myTrips int64
	join             bool // in a transaction the caller began
	keeps            int  // how many of the two rows are there afterwards
	run              func(ctx context.Context, f nestedFixture, tx *runtime.Tx, ids []int) error
}{
	// BEGIN, the batch, COMMIT; mysqlwire runs a batch inside a transaction statement by statement
	{name: "flat", pgTrips: 3, myTrips: 4, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *runtime.Tx, ids []int) error {
		return f.run(ctx, tx, f.insert, ids...)
	}},
	// SAVEPOINT travels with the batch on pgxwire; its release is left to the COMMIT
	{name: "nested", pgTrips: 3, myTrips: 5, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *runtime.Tx, ids []int) error {
		return tx.InTx(ctx, func(in *runtime.Tx) error { return f.run(ctx, in, f.insert, ids...) })
	}},
	// the second batch carries the first one's RELEASE too
	{name: "two nested", pgTrips: 4, myTrips: 6, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *runtime.Tx, ids []int) error {
		for _, id := range ids {
			if err := tx.InTx(ctx, func(in *runtime.Tx) error { return f.run(ctx, in, f.insert, id) }); err != nil {
				return err
			}
		}
		return nil
	}},
	{name: "nested and undone", pgTrips: 4, myTrips: 6, run: func(ctx context.Context, f nestedFixture, tx *runtime.Tx, ids []int) error {
		stop := errors.New("stop")
		if err := tx.InTx(ctx, func(in *runtime.Tx) error {
			if err := f.run(ctx, in, f.insert, ids...); err != nil {
				return err
			}
			return stop
		}); err != stop {
			return fmt.Errorf("the nested transaction: %w", err)
		}
		return nil
	}},
	// a transaction of the caller's own: the release is sent at once
	{name: "joined and nested", pgTrips: 4, myTrips: 6, join: true, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *runtime.Tx, ids []int) error {
		return tx.InTx(ctx, func(in *runtime.Tx) error { return f.run(ctx, in, f.insert, ids...) })
	}},
}

// inTx runs fn in a transaction of d's InTx, or in one the caller begins, joins and commits.
func inTx(ctx context.Context, db *sql.DB, d *runtime.DB, join bool, fn func(tx *runtime.Tx) error) error {
	if !join {
		return d.InTx(ctx, fn)
	}
	own, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = own.Rollback() }()
	tx := d.Join(own)
	defer tx.Close()
	if err := fn(tx); err != nil {
		return err
	}
	return own.Commit()
}

// One database and one table serve every case, on one connection per driver but for the round trips and the
// cases that need a second session; the two drivers run side by side, on rows of their own.
func TestRealEngineNestedTransactions(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, admin *sql.DB) {
		t.Parallel() // the table and the pools are its own
		f := newNestedFixture(t, e, admin)
		// CockroachDB and YugabyteDB name the table of a lock wait, not the blocker: one driver at a time waits
		var waiting sync.Mutex
		canceled := func(t *testing.T, d *runtime.DB, row, base int) {
			waiting.Lock()
			defer waiting.Unlock()
			f.canceled(t, admin, d, row, base)
		}
		for i, wire := range []bool{false, true} {
			t.Run(fmt.Sprint("wire ", wire), func(t *testing.T) {
				t.Parallel()
				base := 1000 * (i + 1)
				db, turns := crossOpen(t, e, wire)
				db.SetMaxOpenConns(1)
				d := runtime.Open(db)
				t.Cleanup(func() { _ = d.Close() })
				ctx := ctxT(t)
				// a transaction the caller began releases its savepoints at once, whatever the driver
				for j, join := range []bool{false, true}[:2-i] {
					at := base + 100*j
					if err := inTx(ctx, db, d, join, func(tx *runtime.Tx) error { return f.undone(ctx, t, tx, at) }); err != nil {
						t.Fatalf("join %v: %v", join, err)
					}
					if got, want := f.ids(t, admin, at, at+99), []int{at + 1, at + 5, at + 6, at + 7}; !slices.Equal(got, want) {
						t.Errorf("join %v: rows %v, want %v", join, got, want)
					}
				}
				if !wire {
					if e.isPG() {
						f.serialization(t, admin, d, base+600)
					}
					canceled(t, d, 3, base+500)
					return
				}
				canceled(t, d, 4, base+500)
				db.SetMaxOpenConns(2) // with one, the statements of a transaction cannot be prepared on the pool
				f.roundTrips(t, admin, db, d, turns, base+300)
			})
		}
	})
}

// roundTrips measures what nestedUses cost on the wire driver of db.
func (f nestedFixture) roundTrips(t *testing.T, admin, db *sql.DB, d *runtime.DB, turns *atomic.Int64, base int) {
	t.Helper()
	ctx := ctxT(t)
	// warm the statements once: every use runs the same
	if err := d.InTx(ctx, func(tx *runtime.Tx) error { return f.run(ctx, tx, f.insert, base+98, base+99) }); err != nil {
		t.Fatal(err)
	}
	for i, u := range nestedUses {
		at := base + 10*i
		var err error
		cost := measure(t, db, turns, func() {
			err = inTx(ctx, db, d, u.join, func(tx *runtime.Tx) error { return u.run(ctx, f, tx, []int{at, at + 1}) })
		})
		if err != nil {
			t.Fatalf("%s: %v", u.name, err)
		}
		want := u.myTrips
		if f.e.isPG() {
			want = u.pgTrips
		}
		if got := f.ids(t, admin, at, at+9); cost != want || len(got) != u.keeps {
			t.Errorf("%s: %d network round trips, want %d; rows %v", u.name, cost, want, got)
		}
	}
}

// A deadlock inside a nested transaction rolls the whole transaction back on the MySQL family, savepoints and
// all: whatever were sent afterwards would run in autocommit. Nothing is, and the outermost InTx runs again.
func TestRealEngineNestedDeadlock(t *testing.T) {
	t.Parallel()
	forEachServer(t, func(t *testing.T, e engine) {
		if !e.isMySQL() {
			t.Skip("the serialization case of TestRealEngineNestedTransactions covers the PostgreSQL family")
		}
		t.Parallel()
		e, admin := fork(t, e)
		f := newNestedFixture(t, e, admin)
		var weight strings.Builder
		weight.WriteString("INSERT INTO " + f.table + " (id, n) VALUES (500, 0)")
		for id := 501; id < 600; id++ {
			fmt.Fprintf(&weight, ", (%d, 0)", id)
		}
		mustExec(t, admin, weight.String())
		db, _ := crossOpen(t, e, true)
		d := runtime.Open(db)
		t.Cleanup(func() { _ = d.Close() })
		ctx := ctxT(t)

		// the other transaction, heavy so that InnoDB picks ours as the victim, holds row 2
		other, err := admin.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = other.Rollback() }()
		var otherID int64
		if err := other.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&otherID); err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{"UPDATE " + f.table + " SET n = n + 1 WHERE id >= 500", "UPDATE " + f.table + " SET n = n + 1 WHERE id = 2"} {
			if _, err := other.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		asked := make(chan error, 1)
		attempts := 0
		err = d.InTx(ctx, func(tx *runtime.Tx) error {
			attempts++
			if err := f.run(ctx, tx, f.insert, 100+attempts); err != nil {
				return err
			}
			err := tx.InTx(ctx, func(in *runtime.Tx) error {
				if err := f.direct(ctx, in, f.touch, 1); err != nil {
					return err
				}
				if attempts == 1 {
					go func() {
						_, err := other.ExecContext(ctx, "UPDATE "+f.table+" SET n = n + 1 WHERE id = 1")
						asked <- err
					}()
					if e.family == famTiDB { // TiDB picks the one that closes the cycle: ours, if the other waits
						eventually(t, "the other transaction waits for row 1", func() bool {
							var n int
							err := admin.QueryRow("SELECT COUNT(*) FROM information_schema.tidb_trx WHERE session_id = ? AND state = 'LockWaiting'", otherID).Scan(&n)
							return err != nil || n > 0
						})
					} else {
						myWaitRunning(t, admin, otherID, "WHERE id = 1")
					}
				}
				return f.direct(ctx, in, f.touch, 2)
			})
			if attempts == 1 {
				if !errors.Is(err, runtime.ErrTxAborted) || myErrNum(err) != 1213 {
					t.Errorf("the deadlocked nested transaction: %v", err)
				}
				if serr := f.direct(ctx, tx, f.insert, 201); !errors.Is(serr, runtime.ErrTxAborted) {
					t.Errorf("a statement around it: %v", serr)
				}
				if serr := f.run(ctx, tx, f.insert, 202); !errors.Is(serr, runtime.ErrTxAborted) {
					t.Errorf("a Run around it: %v", serr)
				}
				if oerr := <-asked; oerr != nil {
					t.Errorf("the other transaction: %v", oerr)
				}
				if oerr := other.Rollback(); oerr != nil {
					t.Errorf("the other transaction: %v", oerr)
				}
			}
			return err
		}, scopeRetry)
		if got := f.ids(t, admin, 100, 299); err != nil || attempts != 2 || !slices.Equal(got, []int{102}) {
			t.Errorf("InTx: %v after %d attempts, rows %v (anything but 102 ran outside a transaction)", err, attempts, got)
		}
	})
}
