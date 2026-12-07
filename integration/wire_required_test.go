package integration

// WithWire(WireRequired): a *sql.DB that cannot run pipelines in a single round trip makes the flush fail
// (before anything is sent) instead of silently running statement by statement; by default the fallback runs
// and is counted by reason.

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/integration/myq"
	"github.com/CAFxX/sqlgen/integration/pgq"
	"github.com/CAFxX/sqlgen/runtime"
)

func itemCount(t *testing.T, db *sql.DB) (n int) {
	t.Helper()
	if err := db.QueryRow("SELECT COUNT(*) FROM sg_items").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func wantRefused(t *testing.T, err error, reason runtime.FallbackReason, detail string) {
	t.Helper()
	if !errors.Is(err, runtime.ErrWireNotApplicable) {
		t.Fatalf("error = %v, want ErrWireNotApplicable", err)
	}
	for _, want := range []string{"WireRequired", reason.String(), detail} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	t.Logf("refused: %v", err)
}

func wantCounted(t *testing.T, st runtime.CacheStats, wire, seq uint64, reason runtime.FallbackReason) {
	t.Helper()
	var sum uint64
	for _, n := range st.FallbackReasons {
		sum += n
	}
	if st.WirePipelines != wire || st.SequentialPipelines != seq || sum != seq || (seq > 0 && st.FallbackReasons[reason] != seq) {
		t.Fatalf("stats wire=%d seq=%d reasons=%v, want wire=%d seq=%d all of them %s", st.WirePipelines, st.SequentialPipelines, st.FallbackReasons, wire, seq, reason)
	}
}

func TestRealEnginePostgresWireRequired(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("pgxwire")
		}
		dsn := e.dsn
		setupItems(t, db)
		queue := func(p *pgq.Pipeline) error { p.InsertItem(1, 1, "a", 1, "new"); return nil }

		plain := pgq.New(openWire(t, dsn, false), runtime.WithWire(runtime.WireRequired))
		wantRefused(t, plain.PipelineTx(ctxT(t), nil, queue), runtime.FallbackNotWireConn, "pgxwire.OpenDB")
		if n := itemCount(t, db); n != 0 {
			t.Fatalf("%d rows written by a refused pipeline", n)
		}
		p := plain.Pipeline(ctxT(t))
		p.InsertItem(2, 1, "b", 1, "new")
		wantRefused(t, p.Flush(), runtime.FallbackNotWireConn, "pgxwire.OpenDB")
		wantCounted(t, plain.CacheStats(), 0, 0, 0)
		plain.Close()

		def := pgq.New(openWire(t, dsn, false))
		if err := def.PipelineTx(ctxT(t), nil, queue); err != nil {
			t.Fatal(err)
		}
		wantCounted(t, def.CacheStats(), 0, 1, runtime.FallbackNotWireConn)
		def.Close()

		mustExec(t, db, "DELETE FROM sg_items")
		wired := pgq.New(openWire(t, dsn, true), runtime.WithWire(runtime.WireRequired))
		if err := wired.PipelineTx(ctxT(t), nil, queue); err != nil {
			t.Fatal(err)
		}
		wantCounted(t, wired.CacheStats(), 1, 0, 0)
		wired.Close()
		if n := itemCount(t, db); n != 1 {
			t.Fatalf("%d rows", n)
		}
	})
}

func TestRealEngineMySQLWireRequired(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("mysqlwire")
		}
		dsn := e.dsn
		setupItems(t, db)
		queue := func(p *myq.Pipeline) error { p.InsertItem(1, 1, "a", 1, "new"); return nil }

		plain := myq.New(openMyWire(t, dsn, false), runtime.WithWire(runtime.WireRequired))
		wantRefused(t, plain.PipelineTx(ctxT(t), nil, queue), runtime.FallbackNotWireConn, "mysqlwire.OpenDB")
		wantCounted(t, plain.CacheStats(), 0, 0, 0)
		plain.Close()
		if n := itemCount(t, db); n != 0 {
			t.Fatalf("%d rows written by a refused pipeline", n)
		}

		def := myq.New(openMyWire(t, dsn, false))
		if err := def.PipelineTx(ctxT(t), nil, queue); err != nil {
			t.Fatal(err)
		}
		wantCounted(t, def.CacheStats(), 0, 1, runtime.FallbackNotWireConn)
		def.Close()
		mustExec(t, db, "DELETE FROM sg_items")

		wdb := openMyWire(t, dsn, true)
		q := myq.New(wdb, runtime.WithWire(runtime.WireRequired))
		defer q.Close()
		if err := q.PipelineTx(ctxT(t), nil, queue); err != nil {
			t.Fatal(err)
		}
		wantCounted(t, q.CacheStats(), 1, 0, 0)
		mustExec(t, db, "DELETE FROM sg_items")

		// in a transaction you began the driver runs the pipeline statement by statement: refused, the
		// transaction stays usable
		tx, err := wdb.BeginTx(ctxT(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		p := q.WithTx(tx).Pipeline(ctxT(t))
		p.InsertItem(2, 1, "b", 1, "new")
		wantRefused(t, p.Flush(), runtime.FallbackUserTx, "PipelineTx")
		if _, err := tx.Exec("INSERT INTO sg_items VALUES (3, 1, 'c', 1, 'new')"); err != nil {
			t.Fatalf("the transaction is not usable: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if n := itemCount(t, db); n != 1 {
			t.Fatalf("%d rows, want only the one the caller wrote", n)
		}
		mustExec(t, db, "DELETE FROM sg_items")

		// the same, counted when the fallback is allowed
		q2 := myq.New(wdb)
		defer q2.Close()
		tx, err = wdb.BeginTx(ctxT(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		p = q2.WithTx(tx).Pipeline(ctxT(t))
		p.InsertItem(2, 1, "b", 1, "new")
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		wantCounted(t, q2.CacheStats(), 0, 1, runtime.FallbackUserTx)

		// one connection: the batch takes it, and runs on its companion
		one := openMyWire(t, dsn, true)
		one.SetMaxOpenConns(1)
		q3 := myq.New(one, runtime.WithWire(runtime.WireRequired))
		defer q3.Close()
		if err := q3.PipelineTx(ctxT(t), nil, queue); err != nil {
			t.Fatal(err)
		}
		wantCounted(t, q3.CacheStats(), 1, 0, 0)
	})
}
