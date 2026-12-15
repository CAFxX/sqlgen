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
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
)

// nestedFixture is a table of a test's own with rows 1 to 4, and the statements on it, registered as
// generated code registers them.
type nestedFixture struct {
	e             engine
	table         string
	insert, touch *genrt.QueryDescriptor
	pair          *genrt.QueryDescriptor // inserts the id and, in the same statement, row 1 again
	nowait        *genrt.QueryDescriptor // locks a row, or fails at once
	rows          *genrt.QueryDescriptor // the rows up to the id
	sleep         *genrt.QueryDescriptor // runs for the seconds given
}

func newNestedFixture(t *testing.T, e engine, db *sql.DB) nestedFixture {
	t.Helper()
	f := nestedFixture{e: e, table: makeTable(t, db, "sg_nested", "CREATE TABLE %s (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)")}
	kind, ph := genrt.EnginePostgres, "$1"
	switch e.family {
	case famMySQL, famTiDB:
		kind, ph = genrt.EngineMySQL, "?"
	case famMariaDB:
		kind, ph = genrt.EngineMariaDB, "?"
	case famCockroach:
		kind = genrt.EngineCockroachDB
	}
	register := func(name string, verb genrt.StmtVerb, before, after string) *genrt.QueryDescriptor {
		return genrt.RegisterDescriptor(kind, &genrt.QueryDescriptor{
			Name: name, StmtVerb: verb, StaticSQL: before + ph + after, Segments: []string{before, after}, Slots: []genrt.Slot{{Kind: genrt.SlotScalar}},
		})
	}
	// gated (after an assertion, on the MySQL flavor) as a generated INSERT is:
	// INSERT ... SELECT <row> ... WHERE <gates>
	insert := "INSERT INTO " + f.table + " (id, n) "
	f.insert = genrt.RegisterDescriptor(kind, &genrt.QueryDescriptor{
		Name: "Insert", StmtVerb: genrt.VerbInsert, StaticSQL: insert + "VALUES (" + ph + ", 0)",
		Segments: []string{insert, "", ", 0", ""},
		Slots: []genrt.Slot{
			{Kind: genrt.SlotInsertValuesOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotInsertValuesClose},
		},
	})
	// gated on the single-round-trip path as a generated UPDATE is: WHERE (<gates>) AND (<its condition>)
	touch := "UPDATE " + f.table + " SET n = n + 1 WHERE "
	f.touch = genrt.RegisterDescriptor(kind, &genrt.QueryDescriptor{
		Name: "Touch", StmtVerb: genrt.VerbUpdate, StaticSQL: touch + "id = " + ph, Segments: []string{touch, "id = ", "", ""},
		Slots: []genrt.Slot{{Kind: genrt.SlotBranchGuardOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardClose}},
	})
	f.pair = register("Pair", genrt.VerbInsert, "INSERT INTO "+f.table+" (id, n) VALUES (", ", 0), (1, 0)")
	f.nowait = register("Nowait", genrt.VerbSelect, "SELECT n FROM "+f.table+" WHERE id = ", " FOR UPDATE NOWAIT")
	f.rows = register("Rows", genrt.VerbSelect, "SELECT id FROM "+f.table+" WHERE id <= ", " ORDER BY id")
	sleep := "SELECT pg_sleep("
	if e.isMySQL() {
		sleep = "SELECT SLEEP("
	}
	f.sleep = register("Sleep", genrt.VerbSelect, sleep, ")")
	mustExec(t, db, "INSERT INTO "+f.table+" (id, n) VALUES (1, 0), (2, 0), (3, 0), (4, 0)")
	return f
}

// run is one Run of tx: desc once per id, each asserted to write its row.
func (f nestedFixture) run(ctx context.Context, tx *sqlgen.Tx, desc *genrt.QueryDescriptor, ids ...int) error {
	return tx.Run(ctx, func(p *sqlgen.Pipeline) {
		rp := (*genrt.Pipeline)(p)
		for _, id := range ids {
			args := genrt.AcquireArgsCap(1)
			*args = append(*args, id)
			rp.QueueExec(desc.StmtID, desc, genrt.RenderInput{}, genrt.MakeVariantKey(desc.StmtID, 0, 0, 0), rp.Slot(desc.StmtID), args, nil).AssertRows(1)
		}
	})
}

// direct is desc as a single statement of tx, as a generated method runs it.
func (f nestedFixture) direct(ctx context.Context, tx *sqlgen.Tx, desc *genrt.QueryDescriptor, id int) error {
	in := genrt.TargetOf(tx)
	_, err := in.Cache.Exec(ctx, in.DB, in.TxCache, true, genrt.MakeVariantKey(desc.StmtID, 0, 0, 0), desc.StmtID, 0, 0, nil, f.e.dialect, desc, &genrt.RenderInput{}, id)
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
func (f nestedFixture) undone(ctx context.Context, t *testing.T, tx *sqlgen.Tx, base int) error {
	t.Helper()
	failedAlone := func(what string, err error) {
		t.Helper()
		if err == nil || errors.Is(err, sqlgen.ErrTxAborted) {
			t.Errorf("%s: %v, want a failure of the nested transaction only", what, err)
		}
	}
	if err := f.run(ctx, tx, f.insert, base+1); err != nil {
		return err
	}
	failedAlone("a unique violation", tx.InTx(ctx, func(in *sqlgen.Tx) error {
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
		_ = tx.InTx(ctx, func(in *sqlgen.Tx) error {
			if err := f.run(ctx, in, f.insert, base+3); err != nil {
				t.Errorf("the insert ahead of the panic: %v", err)
			}
			panic("changed my mind")
		})
	}()
	var failed *sqlgen.TxFailedError
	err := tx.InTx(ctx, func(in *sqlgen.Tx) error {
		_ = f.run(ctx, in, f.insert, base+4, base+1, base+8) // swallowed, part-way through the pipeline
		return nil
	})
	if !errors.As(err, &failed) || failed.Aborted {
		t.Errorf("a swallowed failure: %v", err)
	}
	if err := tx.InTx(ctx, func(mid *sqlgen.Tx) error {
		if err := f.run(ctx, mid, f.insert, base+5); err != nil {
			return err
		}
		failedAlone("nested twice", mid.InTx(ctx, func(in *sqlgen.Tx) error { return f.direct(ctx, in, f.insert, base+1) }))
		return f.direct(ctx, mid, f.insert, base+6)
	}); err != nil {
		return err
	}
	if err := tx.InTx(ctx, func(in *sqlgen.Tx) error { return f.run(ctx, in, f.touch, base+99) }); !errors.Is(err, sqlgen.ErrAssertionFailed) {
		t.Errorf("a failed assertion: %v", err)
	}
	return f.run(ctx, tx, f.insert, base+7)
}

// goesOn runs statements that fail while the callback carries on, at the root of a transaction and in a nested
// one. What is left is the engine's rule, the same at both: PostgreSQL takes nothing more at that level, which
// is undone; the MySQL family undoes the statement alone (all rows of it), and the level, intact, is kept.
func (f nestedFixture) goesOn(ctx context.Context, t *testing.T, admin *sql.DB, d *sqlgen.DB, base int) {
	t.Helper()
	locked := base + 9
	mustExec(t, admin, fmt.Sprintf("INSERT INTO %s (id, n) VALUES (%d, 0)", f.table, locked))
	holder, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET n = n + 1 WHERE id = %d", f.table, locked)); err != nil {
		t.Fatal(err)
	}
	for i, nested := range []bool{false, true} {
		at := base + 20*i + 10
		script := func(tx *sqlgen.Tx) error {
			if err := f.direct(ctx, tx, f.insert, at+1); err != nil {
				return err
			}
			failures := map[string]func() error{"a unique violation": func() error { return f.direct(ctx, tx, f.insert, at+1) }}
			if !f.e.isPG() {
				failures["a statement that fails at its second row"] = func() error { return f.direct(ctx, tx, f.pair, at+2) }
				// MariaDB reports it as a lock wait timeout: the runtime asks the server what that rolled back
				failures["a row that is locked"] = func() error { return f.direct(ctx, tx, f.nowait, locked) }
			}
			for what, fail := range failures {
				if err := fail(); err == nil || errors.Is(err, sqlgen.ErrTxRollbackOnly) {
					t.Errorf("nested %v, %s: %v", nested, what, err)
				}
			}
			if err := f.run(ctx, tx, f.insert, at+3); errors.Is(err, sqlgen.ErrTxRollbackOnly) != f.e.isPG() || errors.Is(err, sqlgen.ErrTxAborted) != (f.e.isPG() && !nested) {
				t.Errorf("nested %v, a run behind them: %v", nested, err)
			}
			return nil
		}
		err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
			if !nested {
				return script(tx)
			}
			if err := f.run(ctx, tx, f.insert, at+4); err != nil {
				return err
			}
			if err := tx.InTx(ctx, script); errors.Is(err, sqlgen.ErrTxRollbackOnly) != f.e.isPG() || errors.Is(err, sqlgen.ErrTxAborted) {
				t.Errorf("the nested transaction that went on: %v", err)
			}
			return f.run(ctx, tx, f.insert, at+5)
		})
		var want []int
		if !f.e.isPG() {
			want = []int{at + 1, at + 3}
		}
		if nested {
			want = append(want, at+4, at+5)
		}
		if failed := f.e.isPG() && !nested; errors.Is(err, sqlgen.ErrTxAborted) != failed || !failed && err != nil {
			t.Errorf("nested %v: InTx: %v", nested, err)
		}
		if got := f.ids(t, admin, at, at+9); !slices.Equal(got, want) {
			t.Errorf("nested %v: rows %v, want %v", nested, got, want)
		}
	}
}

// lost takes the connection away under a transaction, by having the server end it and by canceling a context
// while a statement runs, and has the callback carry on: at either level the statement that finds the
// connection gone, with whatever error the driver has for that, aborts the whole transaction.
func (f nestedFixture) lost(ctx context.Context, t *testing.T, admin *sql.DB, d *sqlgen.DB, base int) {
	t.Helper()
	ask, end := "SELECT CONNECTION_ID()", "KILL %s"
	switch {
	case f.e.family == famCockroach:
		ask, end = "SHOW session_id", "CANCEL SESSION '%s'"
	case f.e.isPG():
		ask, end = "SELECT pg_backend_pid()::text", "SELECT pg_terminate_backend(%s)"
	}
	for i, nested := range []bool{false, true} {
		for j, canceled := range []bool{false, true} {
			at := base + 20*i + 10*j
			what := fmt.Sprintf("nested %v, canceled %v", nested, canceled)
			script := func(tx *sqlgen.Tx) error {
				var session string
				if err := tx.SQL().QueryRowContext(ctx, ask).Scan(&session); err != nil {
					return err
				}
				if err := f.direct(ctx, tx, f.insert, at+1); err != nil {
					return err
				}
				var err error
				if canceled {
					cctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
					defer cancel()
					if err = f.direct(cctx, tx, f.sleep, 30); !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("%s: the canceled statement: %v", what, err)
					}
					if err = f.direct(ctx, tx, f.touch, at+1); err == nil {
						t.Errorf("%s: a statement on the closed connection succeeded", what)
					}
				} else {
					mustExec(t, admin, fmt.Sprintf(end, session))
					eventually(t, "a statement finds the session gone", func() bool { err = f.direct(ctx, tx, f.touch, at+1); return err != nil })
				}
				if next := f.direct(ctx, tx, f.insert, at+2); !errors.Is(next, sqlgen.ErrTxAborted) {
					t.Errorf("%s: a statement behind %v: %v", what, err, next)
				}
				return nil
			}
			err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
				if !nested {
					return script(tx)
				}
				if err := tx.InTx(ctx, script); !errors.Is(err, sqlgen.ErrTxAborted) {
					t.Errorf("%s: the nested transaction: %v", what, err)
				}
				if err := f.direct(ctx, tx, f.insert, at+3); !errors.Is(err, sqlgen.ErrTxAborted) {
					t.Errorf("%s: the transaction around it: %v", what, err)
				}
				return nil
			})
			if !errors.Is(err, sqlgen.ErrTxAborted) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) {
				t.Errorf("%s: InTx: %v", what, err)
			}
			if got := f.ids(t, admin, at, at+9); got != nil {
				t.Errorf("%s: rows %v of a lost transaction", what, got)
			}
		}
	}
}

// retried has the server kill the connection under a transaction of the MySQL family between two of its
// writes, at either level: the transaction is lost ahead of its COMMIT, so a retry policy runs it again, and the
// transaction is applied exactly once. Every attempt writes rows of its own: what is found tells which attempts
// were applied, and TiDB gives up the locks of a killed session only when their TTL (20s) runs out.
func (f nestedFixture) retried(ctx context.Context, t *testing.T, admin *sql.DB, d *sqlgen.DB, base int) {
	t.Helper()
	for i, nested := range []bool{false, true} {
		at := base + 10*i
		attempts := 0
		var lost error
		script := func(tx *sqlgen.Tx) error {
			row := at + 2*attempts
			var session int64
			if err := tx.SQL().QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&session); err != nil {
				return err
			}
			if err := f.direct(ctx, tx, f.insert, row); err != nil {
				return err
			}
			if attempts == 1 {
				myKill(t, admin, session, false)
				eventually(t, "the killed session is gone", func() bool {
					var n int
					err := admin.QueryRow("SELECT COUNT(*) FROM "+f.e.processlist()+" WHERE id = ?", session).Scan(&n)
					return err == nil && n == 0
				})
			}
			err := f.direct(ctx, tx, f.insert, row+1)
			if attempts == 1 {
				lost = err
			}
			return err
		}
		err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
			attempts++
			if nested {
				return tx.InTx(ctx, script)
			}
			return script(tx)
		}, scopeRetry)
		if got := f.ids(t, admin, at, at+9); err != nil || attempts != 2 || !slices.Equal(got, []int{at + 4, at + 5}) {
			t.Errorf("nested %v, the statement behind the kill: %v; InTx: %v after %d attempts, rows %v", nested, lost, err, attempts, got)
		}
	}
}

// statementTimeout runs a nested transaction of a PostgreSQL-family engine into statement_timeout, once while its
// statement runs and once while it waits for a row lock whose holder keeps it until the outermost InTx has
// returned. The savepoint undoes either on PostgreSQL and YugabyteDB, and the transaction goes on; CockroachDB
// cannot return to the savepoint, so there the whole transaction is aborted at once. YugabyteDB, which sqlgen
// cannot tell from PostgreSQL, refuses nearly every COMMIT behind the timed out lock wait, that wait still being
// under way: the outcome is then reported as unknown, and nothing is kept. Now and then the wait is over in time
// and the COMMIT goes through. The table and the pool are its own: the lock wait is not one that canceled should
// find, and YugabyteDB leaves the connection with it.
func statementTimeout(t *testing.T, e engine, admin *sql.DB) {
	t.Helper()
	f := newNestedFixture(t, e, admin)
	db, _ := crossOpen(t, e, false)
	db.SetMaxOpenConns(1)
	d := sqlgen.Open(db)
	t.Cleanup(func() { _ = d.Close() })
	ctx := ctxT(t)
	const locked = 9
	mustExec(t, admin, fmt.Sprintf("INSERT INTO %s (id, n) VALUES (%d, 0)", f.table, locked))
	holder, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET n = n + 1 WHERE id = %d", f.table, locked)); err != nil {
		t.Fatal(err)
	}
	gone := e.family == famCockroach
	for i, c := range []struct {
		what      string
		desc      *genrt.QueryDescriptor
		arg       int
		mayRefuse bool // the engine, the COMMIT behind it
	}{
		{"a statement that runs", f.sleep, 30, false},
		{"a wait for a row lock", f.touch, locked, e.family == famYugabyte},
	} {
		at := 10*i + 10
		err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
			// the timeout must find the statement under way, not still being looked up
			if err := f.direct(ctx, tx, f.touch, at); err != nil {
				return err
			}
			if err := f.run(ctx, tx, f.insert, at+1); err != nil {
				return err
			}
			err := tx.InTx(ctx, func(in *sqlgen.Tx) error {
				if _, err := in.SQL().ExecContext(ctx, "SET LOCAL statement_timeout = '500ms'"); err != nil {
					return err
				}
				err := f.direct(ctx, in, c.desc, c.arg)
				if next := f.direct(ctx, in, f.insert, at+2); !errors.Is(next, sqlgen.ErrTxRollbackOnly) || errors.Is(next, sqlgen.ErrTxAborted) != gone {
					t.Errorf("%s: a statement behind %v: %v", c.what, err, next)
				}
				return err
			})
			var state interface{ SQLState() string }
			if !errors.As(err, &state) || state.SQLState() != "57014" || errors.Is(err, sqlgen.ErrTxAborted) != gone || strings.Contains(err.Error(), "ROLLBACK TO") ||
				errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) { // it sends no COMMIT
				t.Errorf("%s: the timed out nested transaction: %v", c.what, err)
			}
			if err := f.run(ctx, tx, f.insert, at+3); errors.Is(err, sqlgen.ErrTxAborted) != gone || !gone && err != nil {
				t.Errorf("%s: the transaction around it: %v", c.what, err)
			}
			return nil
		})
		want := []int{at + 1, at + 3}
		var state interface{ SQLState() string }
		switch {
		case gone:
			want = nil
			if !errors.Is(err, sqlgen.ErrTxAborted) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) {
				t.Errorf("%s: InTx: %v", c.what, err)
			}
		case c.mayRefuse && err != nil:
			want = nil
			if !errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || !errors.As(err, &state) || state.SQLState() != "XX000" {
				t.Errorf("%s: InTx: %v", c.what, err)
			}
		case err != nil:
			t.Errorf("%s: InTx: %v", c.what, err)
		}
		if got := f.ids(t, admin, at, at+8); !slices.Equal(got, want) {
			t.Errorf("%s: rows %v, want %v", c.what, got, want)
		}
	}
}

// handOut asks for the *sql.Tx while the rows of a statement are read, behind a nested transaction that was
// kept, and sets a savepoint of the caller's own: nothing may be sent into the rows, and the savepoint survives
// whatever sqlgen releases afterwards.
func (f nestedFixture) handOut(ctx context.Context, t *testing.T, admin *sql.DB, d *sqlgen.DB, base int) {
	t.Helper()
	mustExec(t, admin, fmt.Sprintf("INSERT INTO %s (id, n) VALUES (%d, 0), (%d, 0)", f.table, base+1, base+2))
	for i, depth := range []int{0, 1} {
		at := base + 10*i + 10
		script := func(tx *sqlgen.Tx) error {
			if err := tx.InTx(ctx, func(in *sqlgen.Tx) error { return f.run(ctx, in, f.insert, at+1) }); err != nil {
				return err
			}
			in := genrt.TargetOf(tx)
			parts := genrt.BeginParts(in.TxCache, true)
			defer parts.End()
			rows, call, err := in.Cache.Query(ctx, in.DB, in.TxCache, true, genrt.MakeVariantKey(f.rows.StmtID, 0, 0, 0), f.rows.StmtID, 0, 0, nil, f.e.dialect, f.rows, &genrt.RenderInput{}, base+2)
			if err != nil {
				return err
			}
			read := 0
			for rows.Next() {
				tx.SQL()
				read++
			}
			err = errors.Join(rows.Err(), rows.Close())
			genrt.ReleaseRows(nil, 0, &rows, &call, err)
			if err != nil || read < 2 {
				return fmt.Errorf("read %d rows: %w", read, err)
			}
			parts.End()
			parts = genrt.Parts{}
			if _, err := tx.SQL().ExecContext(ctx, "SAVEPOINT mine"); err != nil {
				return err
			}
			if err := tx.InTx(ctx, func(in *sqlgen.Tx) error { return f.run(ctx, in, f.insert, at+2) }); err != nil {
				return err
			}
			if _, err := tx.SQL().ExecContext(ctx, "ROLLBACK TO SAVEPOINT mine"); err != nil {
				return err
			}
			return f.run(ctx, tx, f.insert, at+3)
		}
		err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
			if depth == 0 {
				return script(tx)
			}
			return tx.InTx(ctx, script)
		})
		if got := f.ids(t, admin, at, at+9); err != nil || !slices.Equal(got, []int{at + 1, at + 3}) {
			t.Errorf("depth %d: InTx: %v, rows %v", depth, err, got)
		}
	}
}

// canceled cancels a statement of a nested transaction while it waits for a row lock: the drivers close the
// connection, so the whole transaction is lost, and no retry is asked for.
func (f nestedFixture) canceled(t *testing.T, admin *sql.DB, d *sqlgen.DB, row, base int) {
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
	err = d.InTx(ctx, func(tx *sqlgen.Tx) error {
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
					err := admin.QueryRow("SELECT COUNT(*) FROM "+f.e.processlist()+" WHERE id = ? AND command <> 'Sleep' AND info LIKE ?", id, "%"+f.table+"%").Scan(&n)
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
		err := tx.InTx(cctx, func(in *sqlgen.Tx) error { return f.run(cctx, in, f.touch, row) })
		<-waited
		if !errors.Is(err, sqlgen.ErrTxAborted) || !errors.Is(err, context.Canceled) {
			t.Errorf("the canceled nested transaction: %v", err)
		}
		if err := f.run(ctx, tx, f.insert, base+2); !errors.Is(err, sqlgen.ErrTxAborted) {
			t.Errorf("the transaction around it: %v", err)
		}
		return nil
	}, scopeRetry)
	if !errors.Is(err, sqlgen.ErrTxAborted) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || attempts != 1 {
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
func (f nestedFixture) serialization(t *testing.T, admin *sql.DB, d *sqlgen.DB, base int) {
	t.Helper()
	ctx := ctxT(t)
	attempts := 0
	err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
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
		err := tx.InTx(ctx, func(in *sqlgen.Tx) error {
			if err := f.run(ctx, in, f.insert, base+attempts); err != nil {
				return err
			}
			return f.direct(ctx, in, f.touch, 2)
		})
		if attempts == 1 {
			if !errors.Is(err, sqlgen.ErrTxAborted) {
				t.Errorf("the conflicting nested transaction: %v", err)
			}
			if serr := f.run(ctx, tx, f.insert, base+8); !errors.Is(serr, sqlgen.ErrTxAborted) {
				t.Errorf("the transaction around it: %v", serr)
			}
		}
		return err
	}, sqlgen.Isolation(sql.LevelRepeatableRead), scopeRetry)
	if got := f.ids(t, admin, base, base+9); err != nil || attempts != 2 || !slices.Equal(got, []int{base + 2}) {
		t.Errorf("InTx: %v after %d attempts, rows %v", err, attempts, got)
	}
}

// nestedUses are the ways to write two rows, ids[0] and ids[1], through nested transactions, with the network
// round trips each costs on pgxwire once warm; on mysqlwire, whose START TRANSACTION is a turn of its own, one more.
var nestedUses = []struct {
	name  string
	trips int64
	join  bool // in a transaction the caller began
	keeps int  // how many of the two rows are there afterwards
	run   func(ctx context.Context, f nestedFixture, tx *sqlgen.Tx, ids []int) error
}{
	// the batch, which carries the BEGIN on pgxwire, and the COMMIT
	{name: "flat", trips: 2, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *sqlgen.Tx, ids []int) error {
		return f.run(ctx, tx, f.insert, ids...)
	}},
	// BEGIN and SAVEPOINT travel with the batch on pgxwire; its release is left to the COMMIT
	{name: "nested", trips: 2, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *sqlgen.Tx, ids []int) error {
		return tx.InTx(ctx, func(in *sqlgen.Tx) error { return f.run(ctx, in, f.insert, ids...) })
	}},
	// the second batch carries the first one's RELEASE too
	{name: "two nested", trips: 3, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *sqlgen.Tx, ids []int) error {
		for _, id := range ids {
			if err := tx.InTx(ctx, func(in *sqlgen.Tx) error { return f.run(ctx, in, f.insert, id) }); err != nil {
				return err
			}
		}
		return nil
	}},
	{name: "nested and undone", trips: 3, run: func(ctx context.Context, f nestedFixture, tx *sqlgen.Tx, ids []int) error {
		stop := errors.New("stop")
		if err := tx.InTx(ctx, func(in *sqlgen.Tx) error {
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
	{name: "joined and nested", trips: 3, join: true, keeps: 2, run: func(ctx context.Context, f nestedFixture, tx *sqlgen.Tx, ids []int) error {
		return tx.InTx(ctx, func(in *sqlgen.Tx) error { return f.run(ctx, in, f.insert, ids...) })
	}},
}

// inTx runs fn in a transaction of d's InTx, or in one the caller begins, joins and commits.
func inTx(ctx context.Context, db *sql.DB, d *sqlgen.DB, join bool, fn func(tx *sqlgen.Tx) error) error {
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
		canceled := func(t *testing.T, d *sqlgen.DB, row, base int) {
			waiting.Lock()
			defer waiting.Unlock()
			f.canceled(t, admin, d, row, base)
		}
		if e.isPG() {
			t.Run("statement timeout", func(t *testing.T) {
				t.Parallel()
				statementTimeout(t, e, admin)
			})
		}
		for i, wire := range []bool{false, true} {
			t.Run(fmt.Sprint("wire ", wire), func(t *testing.T) {
				t.Parallel()
				base := 1000 * (i + 1)
				db, turns := crossOpen(t, e, wire)
				db.SetMaxOpenConns(1)
				d := sqlgen.Open(db, myWatchable(e)...)
				t.Cleanup(func() { _ = d.Close() })
				ctx := ctxT(t)
				// a transaction the caller began releases its savepoints at once, whatever the driver
				for j, join := range []bool{false, true}[:2-i] {
					at := base + 100*j
					if err := inTx(ctx, db, d, join, func(tx *sqlgen.Tx) error { return f.undone(ctx, t, tx, at) }); err != nil {
						t.Fatalf("join %v: %v", join, err)
					}
					if got, want := f.ids(t, admin, at, at+99), []int{at + 1, at + 5, at + 6, at + 7}; !slices.Equal(got, want) {
						t.Errorf("join %v: rows %v, want %v", join, got, want)
					}
				}
				f.handOut(ctx, t, admin, d, base+700)
				f.goesOn(ctx, t, admin, d, base+800)
				f.lost(ctx, t, admin, d, base+900)
				if e.isMySQL() {
					f.retried(ctx, t, admin, d, base+940)
				}
				if !wire {
					if e.isPG() {
						f.serialization(t, admin, d, base+600)
					}
					canceled(t, d, 3, base+500)
					return
				}
				canceled(t, d, 4, base+500)
				db.SetMaxOpenConns(0) // no limit: the statements are prepared before the runs that are measured
				db.SetMaxIdleConns(2) // the limit of one lowered it, and measure keeps two
				f.roundTrips(t, admin, db, d, turns, base+300)
			})
		}
	})
}

// roundTrips measures what nestedUses cost on the wire driver of db.
func (f nestedFixture) roundTrips(t *testing.T, admin, db *sql.DB, d *sqlgen.DB, turns *atomic.Int64, base int) {
	t.Helper()
	ctx := ctxT(t)
	// warm the statements once: every use runs the same
	if err := d.InTx(ctx, func(tx *sqlgen.Tx) error { return f.run(ctx, tx, f.insert, base+98, base+99) }); err != nil {
		t.Fatal(err)
	}
	for i, u := range nestedUses {
		at := base + 10*i
		var err error
		cost := measure(t, db, turns, func() {
			err = inTx(ctx, db, d, u.join, func(tx *sqlgen.Tx) error { return u.run(ctx, f, tx, []int{at, at + 1}) })
		})
		if err != nil {
			t.Fatalf("%s: %v", u.name, err)
		}
		want := u.trips
		if !f.e.isPG() {
			want++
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
		d := sqlgen.Open(db)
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
		err = d.InTx(ctx, func(tx *sqlgen.Tx) error {
			attempts++
			if err := f.run(ctx, tx, f.insert, 100+attempts); err != nil {
				return err
			}
			err := tx.InTx(ctx, func(in *sqlgen.Tx) error {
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
						myWaitRunning(t, e, admin, otherID, "WHERE id = 1")
					}
				}
				return f.direct(ctx, in, f.touch, 2)
			})
			if attempts == 1 {
				if !errors.Is(err, sqlgen.ErrTxAborted) || myErrNum(err) != 1213 {
					t.Errorf("the deadlocked nested transaction: %v", err)
				}
				if serr := f.direct(ctx, tx, f.insert, 201); !errors.Is(serr, sqlgen.ErrTxAborted) {
					t.Errorf("a statement around it: %v", serr)
				}
				if serr := f.run(ctx, tx, f.insert, 202); !errors.Is(serr, sqlgen.ErrTxAborted) {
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
