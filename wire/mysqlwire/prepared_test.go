package mysqlwire_test

import (
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/mysqlwire"
)

// serverPrepared returns what the session of db's one connection holds prepared under sqlgen_stmt names, from
// performance_schema (MySQL only: nil, false elsewhere).
func serverPrepared(t *testing.T, e testEngine, db, plain *sql.DB) (map[string]string, bool) {
	t.Helper()
	if e.maria || e.tidb {
		return nil, false
	}
	id := sessionID(t, db)
	rows, err := plain.QueryContext(ctxT(t), "SELECT p.STATEMENT_NAME, p.SQL_TEXT "+
		"FROM performance_schema.prepared_statements_instances p "+
		"JOIN performance_schema.threads th ON th.THREAD_ID = p.OWNER_THREAD_ID "+
		"WHERE th.PROCESSLIST_ID = ? AND p.STATEMENT_NAME LIKE 'sqlgen\\_stmt%\\_%'", id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	held := map[string]string{}
	for rows.Next() {
		var name, text string
		if err := rows.Scan(&name, &text); err != nil {
			t.Fatal(err)
		}
		held[name] = text
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return held, true
}

// The state machine of prepared statements against the real server, on one connection with room for two: three
// statements in turn (each batch takes over the slot of the least recently used one), a batch that fails half-way
// (a duplicate key, after its PREPAREs ran), the application deallocating a statement the connection holds (the next
// batch goes on with literals from the statement that found it missing: one write, not two), in a transaction of its
// own and in the caller's, and a column added to the table. After each, every statement the connection holds is what
// the server holds under its name (MySQL's performance_schema), the server holds no more than two, the rows are
// those of the same work done without pipelines, and no argument value is left in the session. A statement the
// application prepared itself under the name sqlgen_stmt0 is left alone.
func TestPreparedStatementsMatchTheServer(t *testing.T) {
	t.Parallel()
	for _, e := range testEngines {
		e.dsn = dsnFor(e)
		if e.dsn == "" {
			continue
		}
		t.Run(e.name, func(t *testing.T) {
			t.Parallel()
			db, conns, err := mysqlwire.OpenDBPreparing(e.dsn, 2)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			plain, err := sql.Open("mysql", e.dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = plain.Close() })
			ctx := ctxT(t)
			var mu sync.Mutex
			var traces []*genrt.Trace
			k := newKVTable(t, db)
			k.cache = genrt.NewStmtCache(genrt.WithObserver(func(tr *genrt.Trace) {
				mu.Lock()
				defer mu.Unlock()
				traces = append(traces, tr)
			}))
			t.Cleanup(func() { _ = k.cache.Close() })
			if _, err := db.ExecContext(ctx, "PREPARE sqlgen_stmt0 FROM 'SELECT 42'"); err != nil {
				t.Fatal(err)
			}
			want := map[int64]int64{1: 10, 2: 20, 3: 30}
			check := func(step string) {
				t.Helper()
				got := map[int64]int64{}
				for _, r := range k.rows(t, plain) {
					got[r.ID] = r.V
				}
				if !maps.Equal(got, want) {
					t.Fatalf("%s: rows %v, want %v", step, got, want)
				}
				held, off := conns.Held()
				if len(held) != 1 || off[0] {
					t.Fatalf("%s: %d connections, off %v", step, len(held), off)
				}
				var a1, a2 sql.NullString
				if err := db.QueryRowContext(ctx, "SELECT @sqlgen_a1,@sqlgen_a2").Scan(&a1, &a2); err != nil {
					t.Fatal(err)
				}
				if a1.Valid || a2.Valid {
					t.Fatalf("%s: the session keeps argument values: %v %v", step, a1, a2)
				}
				if srv, ok := serverPrepared(t, e, db, plain); ok {
					if len(srv) > 2 {
						t.Fatalf("%s: the server holds %d statements, more than the limit: %v", step, len(srv), srv)
					}
					for name, text := range held[0] {
						if srv[name] != text {
							t.Fatalf("%s: %s holds %q on the server, the connection believes %q",
								step, name, srv[name], text)
						}
					}
				}
			}
			upd := func(delta, id int64) func(p *genrt.Pipeline) error {
				return func(p *genrt.Pipeline) error {
					k.Upd(p, delta, id).AssertRows(1)
					want[id] += delta
					return nil
				}
			}
			run := func(step string, build func(p *genrt.Pipeline) error) {
				t.Helper()
				if err := k.tx(ctx, db, nil, nil, build); err != nil {
					t.Fatalf("%s: %v", step, err)
				}
				check(step)
			}
			for round := range 3 {
				run(fmt.Sprint("update ", round), upd(1, 1))
				run(fmt.Sprint("read ", round), func(p *genrt.Pipeline) error { k.Get(p, 2); return nil })
				run(fmt.Sprint("set ", round), func(p *genrt.Pipeline) error {
					k.SetTS(p, time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC), 3)
					return nil
				})
			}

			// three texts in turn through two slots: each of the 9 batches prepared its text again
			if n := k.cache.Stats().InbandPrepares; n != 9 {
				t.Fatalf("CacheStats.InbandPrepares = %d, want 9", n)
			}

			// a database error after the batch prepared its statements: nothing is committed
			err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
				k.Upd(p, 7, 1)
				k.Ins(p, 2, 0) // duplicate key
				return nil
			})
			if mysqlNumber(err) != 1062 {
				t.Fatalf("duplicate key: %v", err)
			}
			check("failed batch")
			// likewise with an assertion, whose batch ends in a prepared COMMIT or ROLLBACK: the recovery clears the
			// values too
			err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
				k.Upd(p, 7, 1).AssertRows(1)
				k.Ins(p, 2, 0) // duplicate key
				return nil
			})
			if mysqlNumber(err) != 1062 {
				t.Fatalf("duplicate key after an assertion: %v", err)
			}
			check("failed batch with an assertion")

			deallocate := func(step string) {
				t.Helper()
				held, _ := conns.Held()
				for name := range held[0] {
					if _, err := db.ExecContext(ctx, "DEALLOCATE PREPARE "+name); err != nil {
						t.Fatalf("%s: %v", step, err)
					}
				}
			}
			run("warm", upd(1, 1))
			deallocate("own transaction")
			run("after DEALLOCATE", upd(1, 1))

			run("warm in a transaction", upd(1, 2))
			deallocate("caller's transaction")
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			p := genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EngineMySQL)
			k.Upd(p, 1, 2).AssertRows(1)
			want[2]++
			if err := p.Flush(); err != nil {
				t.Fatalf("pipeline in the caller's transaction after DEALLOCATE: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			check("caller's transaction after DEALLOCATE")

			if _, err := plain.ExecContext(ctx, "ALTER TABLE "+k.table+" ADD COLUMN extra INT NULL"); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			seen := len(traces)
			mu.Unlock()
			run("after ALTER TABLE", upd(1, 1))
			run("read after ALTER TABLE", func(p *genrt.Pipeline) error { k.Get(p, 1); return nil })

			// the trace shows the statement prepared, with its placeholders and no argument value
			mu.Lock()
			st := traces[seen].Statements[0]
			mu.Unlock()
			if !st.Prepared || st.SQL != "UPDATE "+k.table+" SET v = v + ? WHERE id = ?" || len(st.Args) != 0 {
				t.Fatalf("trace: %+v", st)
			}
			var own int
			if err := db.QueryRowContext(ctx, "EXECUTE sqlgen_stmt0").Scan(&own); err != nil || own != 42 {
				t.Fatalf("the application's own statement: %d, %v", own, err)
			}
		})
	}
}

// A hot statement run through database/sql (sequential, in a transaction) is prepared on the connection once and
// executed from then on, whatever the transaction: one COM_STMT_PREPARE per connection, where the statement cache's
// own *sql.Stmt took one more per transaction, and database/sql one per call for a statement that is not hot.
func TestHotSequentialStatementsArePreparedOncePerConnection(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		if e.tidb {
			t.Skip("TiDB keeps no Com_stmt_prepare per session")
		}
		k := newKVTable(t, db)
		ctx := ctxT(t)
		db.SetMaxOpenConns(1)
		prepares := func() int64 {
			row, err := onSession(t, db, "SHOW SESSION STATUS LIKE 'Com_stmt_prepare'")
			if err != nil {
				t.Fatal(err)
			}
			n, _ := strconv.ParseInt(row[1], 10, 64)
			return n
		}
		exec := func(tc *genrt.TxStmtCache) {
			t.Helper()
			in := genrt.RenderInput{}
			key, one := genrt.MakeVariantKey(1, 0, 0, 0), int64(1)
			_, err := k.cache.Exec(ctx, db, tc, true, key, 1, 0, 0, nil, genrt.DialectQuestion, k.upd, &in, one, one)
			if err != nil {
				t.Fatal(err)
			}
		}
		before := prepares()
		for range 7 {
			exec(nil)
		}
		// the first call is cold (database/sql prepares it for the call), the second hot already
		if n := prepares() - before; n != 2 {
			t.Fatalf("%d COM_STMT_PREPARE for 7 calls on one connection, want 2", n)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			exec(genrt.NewTxStmtCache(tx))
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if n := prepares() - before; n != 2 {
			t.Fatalf("%d COM_STMT_PREPARE after 3 hot calls in a transaction, want none more", n-2)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 20}, {2, 20}, {3, 30}})

		// a query likewise, its rows those of the table
		for i := range 4 {
			key := genrt.MakeVariantKey(2, 0, 0, 0)
			rows, _, err := k.cache.Query(ctx, db, nil, true, key, 2, 0, 0, nil, genrt.DialectQuestion, k.get,
				&genrt.RenderInput{}, int64(1))
			if err != nil {
				t.Fatal(err)
			}
			var got row
			for rows.Next() {
				if err := rows.Scan(&got.ID, &got.V); err != nil {
					t.Fatal(err)
				}
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil || got != (row{1, 20}) {
				t.Fatalf("query %d: %+v, %v", i, got, err)
			}
		}
		if n := prepares() - before; n != 4 {
			t.Fatalf("%d COM_STMT_PREPARE after 4 queries, want 2 more (the first one cold, then the hot one)", n-2)
		}
		if n := k.cache.Stats().InbandPrepares; n != 2 {
			t.Fatalf("CacheStats.InbandPrepares = %d, want the 2 hot statements", n)
		}
	})
}
