package integration

// Failure injection for a batch in a transaction the caller began (mysqlwire.conn.ExecPipelineAfter): whatever
// fails, nothing of the batch runs outside the transaction it was meant for. Each case says which mechanism keeps
// it: the batch's opening savepoint check (a transaction the server ended runs nothing), the absence of any COMMIT
// in the batch, and the connection closed (the server rolls the transaction back) whenever what the batch left is
// unknown. Nested transactions (their savepoint travels with the batch) behave as on the sequential path.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
)

// myOneUpdate queues an update of row 1 that must change one row.
func myOneUpdate(p *myq.Pipeline) error {
	p.AddScoreOne(1, 1).AssertRows(1)
	return nil
}

// mySessions counts the sessions of the server whose id is id and that match the condition and (" AND ...").
func mySessions(t *testing.T, e engine, admin *sql.DB, id int64, and string) int {
	t.Helper()
	var n int
	if err := admin.QueryRow("SELECT COUNT(*) FROM "+e.processlist()+" WHERE id = ?"+and, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A transaction the server ended under the caller (here a raw COMMIT sent on it; a deadlock or a rollback on
// timeout does the same): the batch's savepoint check fails before any operation, so nothing runs in autocommit
// mode, and the connection is closed. The sequential path would have run the statement on its own (the server
// has no transaction any more): the wire path refuses instead.
func TestRealEngineMySQLWireBatchNeverRunsOutsideAnEndedTransaction(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		myReseed(t, db)
		ctx := ctxT(t)
		wdb := openMyWire(t, e.dsn, true)
		q := myq.New(wdb, myWatchable(e)...)
		defer q.Close()
		for _, end := range []string{"COMMIT", "ROLLBACK"} {
			tx, err := wdb.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			// the server's transaction ends; database/sql's does not
			if _, err := tx.ExecContext(ctx, end); err != nil {
				t.Fatal(err)
			}
			p := q.WithTx(tx).Pipeline(ctx)
			p.AddScoreOne(1, 1).AssertRows(1)
			p.AddScoreOne(1, 2)
			err = p.Flush()
			if !errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("%s: flush on an ended transaction: err = %v, want it to wrap driver.ErrBadConn", end, err)
			}
			if got := mySnap(t, db); got != myPristine {
				t.Fatalf("%s: a statement ran outside the transaction: %s", end, got)
			}
			if err := tx.Commit(); err == nil {
				t.Fatalf("%s: the transaction committed after its connection was closed", end)
			}
			if st := q.CacheStats(); st.SequentialPipelines != 0 {
				t.Fatalf("%s: stats %+v", end, st)
			}
		}
		// the pool goes on with a new connection
		if err := q.PipelineTx(ctx, nil, myOneUpdate); err != nil {
			t.Fatal(err)
		}
	})
}

// A session with autocommit off: SAVEPOINT would begin a transaction of its own where the server ended the
// caller's, so the batch's check would pass. The batch refuses such a session before anything else runs, and the
// pipeline runs sequentially, as it would without mysqlwire: whether autocommit is off from the DSN on or turned off
// inside the transaction.
func TestRealEngineMySQLWireBatchRefusesAutocommitOff(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		sep := "?"
		if strings.Contains(e.dsn, "?") {
			sep = "&"
		}
		for _, tc := range []struct {
			name, dsn, set string
		}{
			{"autocommit=0 in the DSN", e.dsn + sep + "autocommit=0", ""},
			{"SET autocommit=0 in the transaction", e.dsn, "SET autocommit=0"},
		} {
			myReseed(t, db)
			wdb := openMyWire(t, tc.dsn, true)
			q := myq.New(wdb)
			tx, err := wdb.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.set != "" {
				if _, err := tx.ExecContext(ctx, tc.set); err != nil {
					t.Fatal(err)
				}
			}
			p := q.WithTx(tx).Pipeline(ctx)
			p.AddScoreOne(1, 1).AssertRows(1)
			if err := p.Flush(); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got := mySnap(t, db); got != myPristine {
				t.Fatalf("%s: the update is visible before the COMMIT: %s", tc.name, got)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got := mySnap(t, db); got == myPristine {
				t.Fatalf("%s: the update was not committed", tc.name)
			}
			if st := q.CacheStats(); st.SequentialPipelines != 1 || st.WirePipelines != 0 {
				t.Fatalf("%s: stats %+v", tc.name, st)
			}
			q.Close()
		}
	})
}

// A batch in the caller's transaction whose connection dies (KILL CONNECTION) or whose context ends while it runs:
// what ran is unknown, so the connection is closed, the server rolls the whole transaction back (the caller's own
// earlier statement included), and the caller's COMMIT fails: nothing of it survives, nothing ran outside it.
func TestRealEngineMySQLWireBatchLostInATransaction(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		myReseed(t, db)
		wdb := openMyWire(t, e.dsn, true)
		q := myq.New(wdb, myWatchable(e)...)
		defer q.Close()
		for _, how := range []string{"KILL CONNECTION", "context canceled"} {
			lockName, parked, release := myPark(t, e, db)
			ctx, cancel := context.WithCancel(ctxT(t))
			tx, err := wdb.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			var cid int64
			if err := tx.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&cid); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO sg_items VALUES (50, 5, 'before', 0, 'x')"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				p := q.WithTx(tx).Pipeline(ctx)
				p.AddScoreOne(1, 1).AssertRows(1)
				myQueue(p, myParkDesc, lockName)
				p.AddScoreOne(1, 2)
				done <- p.Flush()
			}()
			parked()
			if how == "KILL CONNECTION" {
				myKill(t, db, cid, false)
			} else {
				cancel()
			}
			if e.family == famTiDB {
				release() // TiDB acts on a kill when the lock wait ends
			}
			select {
			case err = <-done:
			case <-time.After(30 * time.Second):
				t.Fatalf("%s: the flush did not return", how)
			}
			cancel()
			t.Logf("%s: %s mid-batch -> %v", e.name, how, err)
			if !errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("%s: err = %v, want it to wrap driver.ErrBadConn", how, err)
			}
			if err := tx.Commit(); err == nil {
				t.Fatalf("%s: the transaction committed after its connection was lost", how)
			}
			if e.family != famTiDB {
				// a session whose client went away may still be running the batch: let it run to its end, which
				// has no COMMIT, so that the session ends and the server rolls its transaction back
				release()
			}
			eventually(t, "the lost session is gone", func() bool { return mySessions(t, e, db, cid, "") == 0 })
			if got := mySnap(t, db); got != myPristine {
				t.Fatalf("%s: state = %s, want the transaction rolled back", how, got)
			}
		}
		if err := q.PipelineTx(ctxT(t), nil, myOneUpdate); err != nil {
			t.Fatalf("pipeline afterwards: %v", err)
		}
	})
}

// A statement of the batch that fails without ending the transaction (KILL QUERY, a lock wait timeout): the
// error is the server's, attributed to that operation; the transaction keeps what ran before it, as on the
// sequential path, and the caller's COMMIT persists exactly that.
func TestRealEngineMySQLWireStatementErrorInATransaction(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		for _, wire := range []bool{false, true} {
			myReseed(t, db)
			ctx := ctxT(t)
			wdb := openMyWire(t, e.dsn, wire)
			q := myq.New(wdb)

			// lock wait timeout: an admin transaction holds row 2
			hold, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := hold.ExecContext(ctx, "UPDATE sg_items SET score = score WHERE id = 2"); err != nil {
				t.Fatal(err)
			}
			tx, err := wdb.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, "SET SESSION innodb_lock_wait_timeout = 1"); err != nil {
				t.Fatal(err)
			}
			p := q.WithTx(tx).Pipeline(ctx)
			p.AddScoreOne(1, 1).AssertRows(1)
			p.AddScoreOne(1, 2).AssertRows(1) // waits for row 2, then times out
			p.AddScoreOne(1, 3)               // never runs
			err = p.Flush()
			_ = hold.Rollback()
			if myErrNum(err) != 1205 {
				t.Fatalf("wire=%v: lock wait timeout: err = %v", wire, err)
			}
			if _, err := tx.ExecContext(ctx, "SET SESSION innodb_lock_wait_timeout = DEFAULT"); err != nil {
				t.Fatalf("wire=%v: the transaction is not usable after the timeout: %v", wire, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("wire=%v: commit: %v", wire, err)
			}
			if got, want := mySnap(t, db), "1/1/n1/11/new;2/1/n2/20/new;3/1/n3/30/new;4/1/n4/40/new;"; got != want {
				t.Fatalf("wire=%v: state after the timeout\n got  %s\n want %s", wire, got, want)
			}
			if st := q.CacheStats(); wire && st.WirePipelines != 1 || !wire && st.SequentialPipelines != 1 {
				t.Fatalf("wire=%v: stats %+v", wire, st)
			}

			// KILL QUERY of a statement of the batch
			myReseed(t, db)
			tx, err = wdb.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			var cid int64
			if err := tx.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&cid); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				p := q.WithTx(tx).Pipeline(ctx)
				p.AddScoreOne(1, 1).AssertRows(1)
				myQueue(p, myKillableDesc)
				p.AddScoreOne(1, 3)
				done <- p.Flush()
			}()
			eventually(t, "the killable statement runs", func() bool {
				return mySessions(t, e, db, cid, " AND info LIKE '%SLEEP(5)%'") > 0
			})
			myKill(t, db, cid, true)
			select {
			case err = <-done:
			case <-time.After(30 * time.Second):
				t.Fatalf("wire=%v: the flush did not return", wire)
			}
			t.Logf("%s wire=%v: KILL QUERY mid-batch -> %v", e.name, wire, err)
			if n := myErrNum(err); n != 1317 && n != 1927 && (e.family != famTiDB || n != 1105) {
				t.Fatalf("wire=%v: KILL QUERY: err = %v", wire, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("wire=%v: commit after KILL QUERY: %v", wire, err)
			}
			if got, want := mySnap(t, db), "1/1/n1/11/new;2/1/n2/20/new;3/1/n3/30/new;4/1/n4/40/new;"; got != want {
				t.Fatalf("wire=%v: state after KILL QUERY\n got  %s\n want %s", wire, got, want)
			}
			q.Close()
		}
	})
}

// A deadlock inside the batch: the server rolls the caller's transaction back. Whichever transaction the server
// picks as the victim, nothing of a rolled-back one survives, sqlgen refuses further work on it (as on the
// sequential path), and the other one commits.
func TestRealEngineMySQLWireDeadlockInATransaction(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		myReseed(t, db)
		ctx := ctxT(t)
		wdb := openMyWire(t, e.dsn, true)
		d := sqlgen.Open(wdb)
		defer d.Close()
		other, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = other.Rollback() }()
		// heavier than the batch's transaction, which MySQL and MariaDB then pick as the victim (TiDB: the other one)
		if _, err := other.ExecContext(ctx, "UPDATE sg_items SET score = score + 100 WHERE id IN (2, 4)"); err != nil {
			t.Fatal(err)
		}
		cids := make(chan int64, 1)
		inTx := make(chan error, 1)
		ranAfter := make(chan bool, 1)
		go func() {
			inTx <- d.InTx(ctx, func(tx *sqlgen.Tx) error {
				var cid int64
				if err := tx.SQL().QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&cid); err != nil {
					return err
				}
				const touch = "UPDATE sg_items SET score = score + 1 WHERE id = 1"
				if _, err := tx.SQL().ExecContext(ctx, touch); err != nil {
					return err
				}
				cids <- cid
				runErr := tx.Run(ctx, func(p *sqlgen.Pipeline) {
					mp := myq.WrapPipeline(p)
					mp.AddScoreOne(1, 2).AssertRows(1) // waits for row 2
					mp.AddScoreOne(1, 3)
				})
				if runErr == nil {
					ranAfter <- false
					return nil
				}
				// the transaction is over: sqlgen refuses anything further in it
				ranAfter <- tx.Run(ctx, func(p *sqlgen.Pipeline) { myq.WrapPipeline(p).AddScoreOne(1, 4) }) == nil
				return runErr
			})
		}()
		var cid int64
		select {
		case cid = <-cids:
		case err := <-inTx:
			t.Fatalf("InTx ended before its batch: %v", err)
		}
		eventually(t, "the batch waits for row 2", func() bool { // the connection's only running query is the batch
			return mySessions(t, e, db, cid, " AND command = 'Query'") > 0
		})
		_, oerr := other.ExecContext(ctx, "UPDATE sg_items SET score = score + 100 WHERE id = 1") // closes the cycle
		err = <-inTx
		if <-ranAfter {
			t.Fatal("a pipeline ran in a transaction the deadlock rolled back")
		}
		t.Logf("%s: deadlock -> InTx: %v; other: %v", e.name, err, oerr)
		switch {
		case err != nil && oerr == nil: // the batch's transaction was the victim
			if myErrNum(err) != 1213 {
				t.Fatalf("InTx: err = %v, want the deadlock", err)
			}
			if err := other.Commit(); err != nil {
				t.Fatal(err)
			}
			if got, want := mySnap(t, db), "1/1/n1/110/new;2/1/n2/120/new;3/1/n3/30/new;4/1/n4/140/new;"; got != want {
				t.Fatalf("state\n got  %s\n want %s", got, want)
			}
		case err == nil && oerr != nil: // the other one was
			if myErrNum(oerr) != 1213 {
				t.Fatalf("other: err = %v, want the deadlock", oerr)
			}
			if got, want := mySnap(t, db), "1/1/n1/11/new;2/1/n2/21/new;3/1/n3/31/new;4/1/n4/40/new;"; got != want {
				t.Fatalf("state\n got  %s\n want %s", got, want)
			}
		default:
			t.Fatalf("want exactly one deadlock victim: InTx %v, other %v", err, oerr)
		}
	})
}

// Nested transactions on the wire path match the sequential path: the savepoint of a nested InTx travels in the
// batch of its first pipeline; a failure in it (an assertion, a database error) undoes the nested transaction only,
// and the outer one goes on and commits the rest.
func TestRealEngineMySQLWireNestedTransactionsMatchSequential(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		type outcome struct{ inner, outer, state string }
		cases := []struct {
			name  string
			inner func(p *myq.Pipeline)
		}{
			{"a nested transaction that commits", func(p *myq.Pipeline) { p.AddScoreOne(10, 2).AssertRows(1) }},
			{"a failed assertion undoes the nested transaction", func(p *myq.Pipeline) {
				p.AddScoreOne(10, 2).AssertRows(1)
				p.AddScoreOne(10, 999).AssertRows(1)
			}},
			{"a database error undoes the nested transaction", func(p *myq.Pipeline) {
				p.AddScoreOne(10, 2)
				p.InsertItem(3, 1, "dup", 0, "x")
			}},
		}
		for _, c := range cases {
			var got [2]outcome
			for wi, wire := range []bool{false, true} {
				myReseed(t, db)
				ctx := ctxT(t)
				wdb := openMyWire(t, e.dsn, wire)
				d := sqlgen.Open(wdb)
				var inner error
				outer := d.InTx(ctx, func(tx *sqlgen.Tx) error {
					first := func(p *sqlgen.Pipeline) { _ = myOneUpdate(myq.WrapPipeline(p)) }
					if err := tx.Run(ctx, first); err != nil {
						return err
					}
					inner = tx.InTx(ctx, func(tx *sqlgen.Tx) error {
						return tx.Run(ctx, func(p *sqlgen.Pipeline) { c.inner(myq.WrapPipeline(p)) })
					})
					return tx.Run(ctx, func(p *sqlgen.Pipeline) { myq.WrapPipeline(p).AddScoreOne(1, 4).AssertRows(1) })
				})
				got[wi] = outcome{myErrKind(inner), myErrKind(outer), mySnap(t, db)}
				st := d.CacheStats()
				if wire && st.SequentialPipelines != 0 || !wire && st.WirePipelines != 0 {
					t.Fatalf("%s wire=%v: stats %+v", c.name, wire, st)
				}
				_ = d.Close()
			}
			if got[0] != got[1] {
				t.Fatalf("%s:\n sequential %+v\n wire       %+v", c.name, got[0], got[1])
			}
			if got[1].outer != "" {
				t.Fatalf("%s: the outer transaction failed: %+v", c.name, got[1])
			}
		}
	})
}
