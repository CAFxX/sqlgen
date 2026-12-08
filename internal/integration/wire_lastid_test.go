package integration

// ExecFuture.Result().LastInsertId() must be the same on the single-round-trip path and on the sequential
// path: on the MySQL family the key the INSERT generated (the first one of a multi-row INSERT, 0 when it
// generated none), on the $N dialects ErrLastInsertIDNotAvailable.

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

// lastIDString renders what a future's sql.Result says about the key and the affected rows.
func lastIDString(f *sqlgen.ExecFuture) string {
	res, err := f.Result()
	if err != nil {
		return "result: " + strings.ReplaceAll(err.Error(), "\n", " ")
	}
	id, ierr := res.LastInsertId()
	n, _ := res.RowsAffected()
	if ierr != nil {
		return fmt.Sprintf("id=<%v> rows=%d", ierr, n)
	}
	return fmt.Sprintf("id=%d rows=%d", id, n)
}

func TestRealEngineMySQLLastInsertIDMatchesSequential(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL family; the $N dialects are TestRealEnginePostgresLastInsertIDIsUnavailable")
		}
		dsn := e.dsn
		setupItems(t, db)
		mustExec(t, db, "DROP TABLE IF EXISTS sg_fwd_auto")
		mustExec(t, db, "CREATE TABLE sg_fwd_auto (id BIGINT AUTO_INCREMENT PRIMARY KEY, v BIGINT NOT NULL)")
		t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS sg_fwd_auto") })
		reset := func() {
			mustExec(t, db, "DELETE FROM sg_items")
			mustExec(t, db, "TRUNCATE TABLE sg_fwd_auto") // restarts AUTO_INCREMENT: both paths see the same ids
			mustExec(t, db, "INSERT INTO sg_fwd_auto (id, v) VALUES (100, 0)")
			mustExec(t, db, "INSERT INTO sg_items VALUES (1, 1, 'n1', 10, 'new')")
		}
		autoRows := func() string {
			rows, err := db.Query("SELECT id, v FROM sg_fwd_auto ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var sb strings.Builder
			for rows.Next() {
				var id, v int64
				if err := rows.Scan(&id, &v); err != nil {
					t.Fatal(err)
				}
				fmt.Fprintf(&sb, "%d=%d;", id, v)
			}
			return sb.String()
		}
		for _, sc := range []struct {
			name string
			// wantWire: the pipeline is expected on the single-round-trip path (false: it falls back)
			wantWire bool
			build    func(p *myq.Pipeline) func() string
		}{
			{"a generated id", true, func(p *myq.Pipeline) func() string {
				a := p.FwdAutoInsert(7)
				return func() string { return lastIDString(a) }
			}},
			{"several INSERTs and an UPDATE", true, func(p *myq.Pipeline) func() string {
				a := p.FwdAutoInsert(1)
				b := p.FwdAutoInsert(2)
				u := p.FwdSetScore(sqlgen.Val(int64(5)), sqlgen.Val(int64(1)))
				c := p.FwdAutoInsert(3)
				return func() string {
					return strings.Join([]string{lastIDString(a), lastIDString(b), lastIDString(u), lastIDString(c)}, " | ")
				}
			}},
			{"a multi-row INSERT reports the first id", true, func(p *myq.Pipeline) func() string {
				p.FwdAutoInsert(1)
				m := p.FwdAutoInsertTwo(2, 3)
				return func() string { return lastIDString(m) }
			}},
			{"an INSERT that sets the AUTO_INCREMENT column itself (documented difference)", true, func(p *myq.Pipeline) func() string {
				x := p.FwdAutoInsertIgnore(200, 1)
				return func() string { return lastIDString(x) }
			}},
			{"ODKU update (documented difference)", true, func(p *myq.Pipeline) func() string {
				x := p.FwdAutoUpsert(100, 1)
				return func() string { return lastIDString(x) }
			}},
			{"REPLACE (documented difference)", true, func(p *myq.Pipeline) func() string {
				x := p.FwdAutoReplace(100, 1)
				return func() string { return lastIDString(x) }
			}},
			{"an INSERT that generates no id does not leak the previous one (no AUTO_INCREMENT column)", true, func(p *myq.Pipeline) func() string {
				p.FwdAutoInsert(1)
				i := p.InsertItem(9, 1, "plain", 1, "new")
				return func() string { return lastIDString(i) }
			}},
			{"inside If branches", true, func(p *myq.Pipeline) func() string {
				g := p.GetItem(1)
				var in, out *sqlgen.ExecFuture
				p.If(g.Found(), func(p *myq.Pipeline) { in = p.FwdAutoInsert(8) }).
					Else(func(p *myq.Pipeline) { out = p.FwdAutoInsert(9) })
				p.If(myq.GetItemWhere(g).ScoreAbove(1000), func(p *myq.Pipeline) { p.FwdAutoInsert(10) })
				return func() string { return lastIDString(in) + " | " + lastIDString(out) }
			}},
			{"with value forwarding", true, func(p *myq.Pipeline) func() string {
				a := p.FwdAutoInsert(7).AssertRows(1)
				id := a.LastInsertIDArg()
				c := p.FwdInsertItem(id, "auto", sqlgen.Val(int64(1))).AssertRows(1)
				return func() string { return lastIDString(a) + " | " + lastIDString(c) }
			}},
			{"a statement that reads LAST_INSERT_ID() itself runs sequentially", false, func(p *myq.Pipeline) func() string {
				a := p.FwdAutoInsert(7)
				c := p.FwdAutoChild()
				return func() string { return lastIDString(a) + " | " + lastIDString(c) }
			}},
		} {
			t.Run(strings.ReplaceAll(sc.name, " ", "_"), func(t *testing.T) {
				type outcome struct {
					report, state, err string
					wire, seq          uint64
				}
				var got [2]outcome
				for i, wire := range []bool{false, true} {
					reset()
					q := myq.New(openMyWire(t, dsn, wire))
					var report func() string
					err := q.PipelineTx(ctxT(t), nil, func(p *myq.Pipeline) error { report = sc.build(p); return nil })
					st := q.CacheStats()
					got[i] = outcome{report(), autoRows() + mySnapshot(t, db), myErrKind(err), st.WirePipelines, st.SequentialPipelines}
					q.Close()
				}
				t.Logf("sequential: %+v", got[0])
				t.Logf("wire:       %+v", got[1])
				if got[0].err != "" || got[1].err != "" {
					t.Fatalf("errors: %q, %q", got[0].err, got[1].err)
				}
				if strings.Contains(sc.name, "documented difference") {
					// DOCS "Known divergences": the driver reports the explicit value, the server's
					// LAST_INSERT_ID() (the single-round-trip path) does not change
					// (an ODKU that updates and a REPLACE report the key of the row they set, here 100, and
					// touched two rows: the old one and the new one)
					seq, wire := "id=200 rows=1", "id=0 rows=1"
					if !strings.Contains(sc.name, "AUTO_INCREMENT") {
						seq, wire = "id=100 rows=2", "id=0 rows=2"
					}
					if got[0].report != seq || got[1].report != wire || got[0].state != got[1].state {
						t.Fatalf("key set by the statement: sequential %+v, wire %+v", got[0], got[1])
					}
				} else if got[0].report != got[1].report || got[0].state != got[1].state {
					t.Fatalf("wire path diverges from the sequential path:\n  sequential %+v\n  wire       %+v", got[0], got[1])
				} else if strings.Contains(got[0].report, "<") || strings.Contains(got[0].report, "id=0 rows=1 | id=0 rows=1") {
					t.Fatalf("a generated id must be reported: %s", got[0].report)
				}
				wantWire := [2]uint64{0, 1}
				if sc.wantWire {
					wantWire = [2]uint64{1, 0}
				}
				if got[0].wire != 0 || got[0].seq != 1 || [2]uint64{got[1].wire, got[1].seq} != wantWire {
					t.Fatalf("CacheStats{Wire,Sequential}: sequential run %d,%d, wire run %d,%d (want %v)", got[0].wire, got[0].seq, got[1].wire, got[1].seq, wantWire)
				}
			})
		}
	})
}

// PostgreSQL, CockroachDB and YugabyteDB have no generated-key result: the error is the same on the
// sequential and on the single-round-trip path (and not the driver's own).
func TestRealEnginePostgresLastInsertIDIsUnavailable(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("$N dialects only")
		}
		dsn := e.dsn
		setupItems(t, db)
		for _, wire := range []bool{false, true} {
			mustExec(t, db, "DELETE FROM sg_items")
			q := pgq.New(openWire(t, dsn, wire))
			var a, b *sqlgen.ExecFuture
			err := q.PipelineTx(ctxT(t), nil, func(p *pgq.Pipeline) error {
				a = p.InsertItem(1, 1, "a", 1, "new")
				b = p.InsertItem(2, 1, "b", 1, "new")
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range []*sqlgen.ExecFuture{a, b} {
				res, err := f.Result()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := res.LastInsertId(); err == nil || err.Error() != sqlgen.ErrLastInsertIDNotAvailable.Error() {
					t.Fatalf("wire=%v: LastInsertId error = %v, want %v", wire, err, sqlgen.ErrLastInsertIDNotAvailable)
				}
				if n, err := res.RowsAffected(); n != 1 || err != nil {
					t.Fatalf("wire=%v: RowsAffected = %d, %v", wire, n, err)
				}
			}
			st := q.CacheStats()
			if (wire && st.WirePipelines != 1) || (!wire && st.SequentialPipelines != 1) {
				t.Fatalf("wire=%v: stats %+v", wire, st)
			}
			q.Close()
		}
	})
}
