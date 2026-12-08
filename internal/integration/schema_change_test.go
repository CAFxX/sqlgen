package integration

// A schema change under a running application must not leave hot statements broken: the statements the
// runtime prepared on its own initiative (and what the drivers cached for their text) go stale.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

// staleOps is what the schema-change test needs from a generated package.
type staleOps struct {
	get      func(ctx context.Context, id int64) error
	inTx     func(ctx context.Context, opts ...sqlgen.TxOption) error
	pipeline func(ctx context.Context, opts ...sqlgen.TxOption) error
	userTx   func(ctx context.Context) error // runs the statement in a transaction the caller owns
	holdView func(ctx context.Context) error // like userTx, but the view is never closed
	stats    func() sqlgen.CacheStats
}

func pgStaleOps(t *testing.T, db *sql.DB) staleOps {
	q := pgq.New(db)
	t.Cleanup(func() { _ = q.Close() })
	get := func(q *pgq.Queries, ctx context.Context) error { _, err := q.GetItem(ctx, 1); return err }
	var held []*pgq.Queries // views of finished transactions the caller never closed
	t.Cleanup(func() { held = nil })
	user := func(ctx context.Context, closeView bool) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		view := q.WithTx(tx)
		if closeView {
			defer func() { _ = view.Close() }()
		} else {
			held = append(held, view)
		}
		if err := get(view, ctx); err != nil {
			return err
		}
		return tx.Commit()
	}
	return staleOps{
		get: func(ctx context.Context, _ int64) error { return get(q, ctx) },
		inTx: func(ctx context.Context, opts ...sqlgen.TxOption) error {
			return q.InTx(ctx, nil, func(q *pgq.Queries) error { return get(q, ctx) }, opts...)
		},
		pipeline: func(ctx context.Context, opts ...sqlgen.TxOption) error {
			var f *sqlgen.RowFuture[pgq.Item]
			if err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { f = p.GetItem(1); return nil }, opts...); err != nil {
				return err
			}
			_, err := f.Get()
			return err
		},
		userTx:   func(ctx context.Context) error { return user(ctx, true) },
		holdView: func(ctx context.Context) error { return user(ctx, false) },
		stats:    q.CacheStats,
	}
}

func myStaleOps(t *testing.T, db *sql.DB) staleOps {
	q := myq.New(db)
	t.Cleanup(func() { _ = q.Close() })
	get := func(q *myq.Queries, ctx context.Context) error { _, err := q.GetItem(ctx, 1); return err }
	var held []*myq.Queries
	t.Cleanup(func() { held = nil })
	user := func(ctx context.Context, closeView bool) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		view := q.WithTx(tx)
		if closeView {
			defer func() { _ = view.Close() }()
		} else {
			held = append(held, view)
		}
		if err := get(view, ctx); err != nil {
			return err
		}
		return tx.Commit()
	}
	return staleOps{
		get: func(ctx context.Context, _ int64) error { return get(q, ctx) },
		inTx: func(ctx context.Context, opts ...sqlgen.TxOption) error {
			return q.InTx(ctx, nil, func(q *myq.Queries) error { return get(q, ctx) }, opts...)
		},
		pipeline: func(ctx context.Context, opts ...sqlgen.TxOption) error {
			var f *sqlgen.RowFuture[myq.Item]
			if err := q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error { f = p.GetItem(1); return nil }, opts...); err != nil {
				return err
			}
			_, err := f.Get()
			return err
		},
		userTx:   func(ctx context.Context) error { return user(ctx, true) },
		holdView: func(ctx context.Context) error { return user(ctx, false) },
		stats:    q.CacheStats,
	}
}

// TestRealEngineSchemaChangeDoesNotBreakHotStatements changes the type of a result column under statements
// that are prepared and cached, and checks what every way of running them observes afterwards. The pool keeps
// few connections, so every step meets one that holds the stale state.
func TestRealEngineSchemaChangeDoesNotBreakHotStatements(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		ddl, err := sql.Open(e.driver, e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ddl.Close() })
		db.SetMaxOpenConns(0) // no limit: a promotion inside a transaction is done when the call returns
		db.SetMaxIdleConns(2)
		setupItems(t, ddl)
		mustExec(t, ddl, "INSERT INTO sg_items VALUES (1, 1, 'a', 10, 'new')")
		var ops staleOps
		if e.isPG() {
			ops = pgStaleOps(t, db)
		} else {
			ops = myStaleOps(t, db)
		}
		ctx := ctxT(t)
		types := [2]string{"TEXT", "VARCHAR(100)"}
		if e.isMySQL() {
			types = [2]string{"VARCHAR(120)", "VARCHAR(100)"}
		}
		version := 0
		// change gives the name column another string type. Dropping and adding it works everywhere.
		change := func() {
			t.Helper()
			typ := types[version%2]
			version++
			mustExec(t, ddl, "ALTER TABLE sg_items DROP COLUMN name")
			mustExec(t, ddl, fmt.Sprintf("ALTER TABLE sg_items ADD COLUMN name %s NOT NULL DEFAULT 'a'", typ))
		}
		warm := func(step string, run func(context.Context) error) {
			t.Helper()
			for i := 0; i < 6; i++ {
				if err := run(ctx); err != nil {
					t.Fatalf("%s: warm-up call %d: %v", step, i, err)
				}
			}
		}
		healthy := func(step string, run func(context.Context) error) {
			t.Helper()
			for i := 0; i < 6; i++ {
				if err := run(ctx); err != nil {
					t.Fatalf("%s: call %d after the schema change: %v", step, i, err)
				}
			}
		}
		get := func(ctx context.Context) error { return ops.get(ctx, 1) }
		inTxRetry := func(ctx context.Context) error { return ops.inTx(ctx, scopeRetry) }
		pipelineRetry := func(ctx context.Context) error { return ops.pipeline(ctx, scopeRetry) }
		// CockroachDB plans again after this change (and its DDL is slow): only the other cases run there.
		replans := e.family == famCockroach

		// Outside a transaction every call succeeds: the stale statement is replaced and the call run again.
		warm("autocommit", get)
		change()
		healthy("autocommit", get)

		if !replans {
			// A managed transaction with a retry policy runs the attempt again (a pipeline's alike).
			warm("InTx with retry", inTxRetry)
			warm("PipelineTx with retry", pipelineRetry)
			change()
			healthy("InTx with retry", inTxRetry)
			healthy("PipelineTx with retry", pipelineRetry)

			// In a transaction the caller owns the error reaches the caller once; the cache is healthy.
			warm("user transaction", ops.userTx)
			change()
			if err := ops.userTx(ctx); err != nil {
				t.Logf("user transaction: first call after the schema change: %v", err)
			}
			healthy("user transaction", ops.userTx)
			healthy("after a user transaction, autocommit", get)
		}

		// A prepared statement the server no longer has (a pooler, DEALLOCATE ALL) is stale as well.
		if e.isPG() {
			warm("deallocated", get)
			var conns [2]*sql.Conn
			for i := range conns {
				if conns[i], err = db.Conn(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := conns[i].ExecContext(ctx, "DEALLOCATE ALL"); err != nil {
					t.Fatal(err)
				}
			}
			for _, c := range conns {
				_ = c.Close()
			}
			healthy("deallocated", get)
		}

		// A view of a finished transaction that was never closed still holds the stale statement.
		if !replans {
			warm("unclosed view", ops.holdView)
			warm("unclosed view, autocommit", get)
			change()
			healthy("unclosed view, autocommit", get)
		}
		if st := ops.stats(); e.isPG() && !replans && st.Invalidations == 0 {
			t.Fatalf("no statement was invalidated: %+v", st)
		}
	})
}

// TestRealEngineWireParamTypesSurviveASchemaChange widens a column a forwarded value is written to: the
// single-round-trip path casts the value to the parameter type it had cached, which no longer fits.
func TestRealEngineWireParamTypesSurviveASchemaChange(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("only the $N dialect describes parameter types")
		}
		setupItems(t, db)
		narrow := func(typ string, score int64) {
			mustExec(t, db, "ALTER TABLE sg_items DROP COLUMN score")
			mustExec(t, db, fmt.Sprintf("ALTER TABLE sg_items ADD COLUMN score %s NOT NULL DEFAULT %d", typ, score))
		}
		mustExec(t, db, "INSERT INTO sg_items VALUES (1, 1, 'a', 10, 'new'), (2, 1, 'b', 10, 'two')")
		wdb := openWire(t, e.dsn, true)
		ctx := ctxT(t)
		retry := sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy())
		copyScore := func(p *pgq.Pipeline) { p.FwdSetScore(p.FwdScoreOf(1).Arg(), p.FwdIDsByStatus("two").Arg()) }
		queue := func(p *pgq.Pipeline) error { copyScore(p); return nil }
		inPipeline := func(q *pgq.Queries) error {
			p := q.Pipeline(ctx)
			copyScore(p)
			return p.Flush()
		}
		// In a transaction of the caller's, or of sqlgen's without retries, the call that meets the change
		// fails; every later one casts to the new types.
		ways := []struct {
			name      string
			failsOnce bool
			run       func(q *pgq.Queries) error
		}{
			{"Flush", false, inPipeline},
			{"PipelineTx", false, func(q *pgq.Queries) error { return q.PipelineTx(ctx, nil, queue) }},
			{"PipelineTx with retry", false, func(q *pgq.Queries) error { return q.PipelineTx(ctx, nil, queue, retry) }},
			{"InTx", true, func(q *pgq.Queries) error { return q.InTx(ctx, nil, inPipeline) }},
			{"InTx with retry", false, func(q *pgq.Queries) error { return q.InTx(ctx, nil, inPipeline, retry) }},
			{"WithTx", true, func(q *pgq.Queries) error {
				tx, err := wdb.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback() }()
				if err := inPipeline(q.WithTx(tx)); err != nil {
					return err
				}
				return tx.Commit()
			}},
		}
		fresh := func() *pgq.Queries {
			q := pgq.New(wdb, sqlgen.WithWire(sqlgen.WireRequired))
			t.Cleanup(func() { _ = q.Close() })
			return q
		}
		warm := func(name string, run func(q *pgq.Queries) error) *pgq.Queries {
			q := fresh()
			for k := range 2 {
				if err := run(q); err != nil {
					t.Fatalf("%s: warm-up %d: %v", name, k, err)
				}
			}
			return q
		}
		// beside the copy, a statement that casts nothing: it fails under the constraint added below
		besides := []struct {
			name string
			run  func(q *pgq.Queries, queue func(*pgq.Pipeline)) error
			q    *pgq.Queries
		}{
			{name: "Flush", run: func(q *pgq.Queries, queue func(*pgq.Pipeline)) error {
				p := q.Pipeline(ctx)
				queue(p)
				return p.Flush()
			}},
			{name: "InTx with retry", run: func(q *pgq.Queries, queue func(*pgq.Pipeline)) error {
				return q.InTx(ctx, nil, func(q *pgq.Queries) error {
					p := q.Pipeline(ctx)
					queue(p)
					return p.Flush()
				}, retry)
			}},
		}
		narrow("INT4", 10)
		caches := make([]*pgq.Queries, len(ways)) // each way meets the change with descriptions of its own
		for i, w := range ways {
			caches[i] = warm(w.name, w.run)
		}
		for i, b := range besides {
			besides[i].q = warm(b.name, func(q *pgq.Queries) error { return b.run(q, copyScore) })
		}
		narrow("BIGINT", 3_000_000_000)
		for i, w := range ways {
			mustExec(t, db, "UPDATE sg_items SET score = 1 WHERE id = 2")
			for k := range 2 {
				if err := w.run(caches[i]); (err != nil) != (k == 0 && w.failsOnce) {
					t.Fatalf("%s: call %d after the column widened: %v", w.name, k, err)
				}
			}
			var got int64
			if err := db.QueryRow("SELECT score FROM sg_items WHERE id = 2").Scan(&got); err != nil || got != 3_000_000_000 {
				t.Fatalf("%s: score = %d, %v", w.name, got, err)
			}
		}

		// A data error that no schema change explains is final: the batch ran once, whatever it did that a
		// rollback does not undo. The same where the types did change (the descriptions in besides are of
		// before) but the statement that failed casts with none of them.
		if e.name == "yugabyte" {
			return // sequence values are cached per backend: they count nothing
		}
		q := fresh()
		run := ways[1].run
		if err := run(q); err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, "DROP SEQUENCE IF EXISTS sg_ran")
		mustExec(t, db, "CREATE SEQUENCE sg_ran CACHE 1")
		t.Cleanup(func() { _, _ = db.Exec("DROP SEQUENCE IF EXISTS sg_ran CASCADE") })
		if _, err := db.Exec("ALTER TABLE sg_items ADD CONSTRAINT sg_boom CHECK (CASE WHEN status = 'fwd' OR status = 'two' AND score = 666 THEN nextval('sg_ran') / 0 > 0 ELSE true END)"); err != nil {
			t.Logf("no such constraint here: %v", err)
			return
		}
		mustExec(t, db, "UPDATE sg_items SET score = 666 WHERE id = 1")
		err := run(q)
		var st interface{ SQLState() string }
		if !errors.As(err, &st) || st.SQLState() != "22012" {
			t.Fatalf("PipelineTx under the constraint: %v", err)
		}
		ran := int64(0) // the value sg_ran last gave out
		ranOnce := func(what string) {
			t.Helper()
			var next int64
			if err := db.QueryRow("SELECT nextval('sg_ran')").Scan(&next); err != nil || next != ran+2 {
				t.Fatalf("%s: the failing batch ran %d times, %v", what, next-ran-1, err)
			}
			ran = next
		}
		ranOnce("PipelineTx")
		mustExec(t, db, "UPDATE sg_items SET score = 1 WHERE id = 1")
		for _, b := range besides {
			err := b.run(b.q, func(p *pgq.Pipeline) {
				copyScore(p)
				p.FwdInsertItem(sqlgen.Val(int64(50)), "x", sqlgen.Val(int64(1)))
			})
			if !errors.As(err, &st) || st.SQLState() != "22012" {
				t.Fatalf("%s: a statement beside the copy under the constraint: %v", b.name, err)
			}
			ranOnce(b.name)
		}
	})
}

// A statement that commits and then fails with the error of a stale statement was executed: it must not be
// run again, whether the call is prepared or not.
func TestRealEngineProcedureFailingAfterCommitRunsOnce(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PL/pgSQL transaction control")
		}
		ctx := ctxT(t)
		drop := func() {
			_, _ = db.Exec("DROP PROCEDURE IF EXISTS sg_once_p")
			_, _ = db.Exec("DROP TABLE IF EXISTS sg_once")
			_, _ = db.Exec("DROP TABLE IF EXISTS sg_once_fail")
		}
		drop()
		t.Cleanup(drop)
		mustExec(t, db, "CREATE TABLE sg_once (n INT)")
		mustExec(t, db, "CREATE TABLE sg_once_fail (fail BOOL)")
		mustExec(t, db, "INSERT INTO sg_once_fail VALUES (false)")
		want := 0
		for _, r := range [][2]string{{"26000", "gone"}, {"0A000", "cached plan must not change result type"}} {
			raise := fmt.Sprintf("ERRCODE = '%s', MESSAGE = '%s'", r[0], r[1])
			mustExec(t, db, "DROP PROCEDURE IF EXISTS sg_once_p")
			mustExec(t, db, "CREATE PROCEDURE sg_once_p() LANGUAGE plpgsql AS $$ BEGIN "+
				"IF (SELECT fail FROM sg_once_fail) THEN INSERT INTO sg_once VALUES (1); COMMIT; RAISE EXCEPTION USING "+raise+"; END IF; END $$")
			// without arguments pgx runs an unprepared call in the simple protocol, which CockroachDB lets commit
			cache := genrt.NewStmtCache()
			desc := &genrt.QueryDescriptor{StmtID: 990, StmtVerb: genrt.VerbOther, StaticSQL: "CALL sg_once_p()", Segments: []string{"CALL sg_once_p()"}}
			for _, prepared := range []bool{false, true} {
				call := func() error {
					_, err := cache.Exec(ctx, db, nil, prepared, genrt.MakeVariantKey(990, 0, 0, 0), 990, 0, 0, nil, genrt.DialectDollar, desc, &genrt.RenderInput{})
					return err
				}
				mustExec(t, db, "UPDATE sg_once_fail SET fail = false")
				for i := 0; i < 6; i++ {
					if err := call(); err != nil {
						t.Fatalf("warm-up: %v", err)
					}
				}
				mustExec(t, db, "UPDATE sg_once_fail SET fail = true")
				err := call()
				var st interface{ SQLState() string }
				// the procedure's own error: it got as far as its COMMIT. CockroachDB instead loses the portal
				// of a prepared call that commits.
				if !errors.As(err, &st) || st.SQLState() != r[0] && (e.family != famCockroach || !prepared || st.SQLState() != "34000") {
					t.Fatalf("%s prepared=%v: %v", raise, prepared, err)
				}
				want++
				var got int
				if qerr := db.QueryRow("SELECT COUNT(*) FROM sg_once").Scan(&got); qerr != nil || got != want {
					t.Fatalf("%s prepared=%v: one failing call (%v) left %d rows, want %d (%v)", raise, prepared, err, got, want, qerr)
				}
			}
			_ = cache.Close()
		}
	})
}
