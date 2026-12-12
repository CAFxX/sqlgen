package pgxwire_test

// These tests run against real PostgreSQL-protocol servers and are skipped when no DSN is configured:
//
//	. ../../scripts/engines-env.sh && go test -race ./...
//
// They drive genrt.Pipeline directly with hand-written descriptors (the integration module covers the
// generated-code path and the wire-vs-sequential differential on top of this driver).

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

type testEngine struct {
	name, env string
	crdb      bool
	yb        bool // YugabyteDB: PostgreSQL protocol, a few features missing (see the tests that check it)
}

var testEngines = []testEngine{
	{"postgres15", "SQLGEN_POSTGRES15_DSN", false, false},
	{"postgres18", "SQLGEN_POSTGRES18_DSN", false, false},
	{"cockroach", "SQLGEN_COCKROACH_DSN", true, false},
	{"yugabyte", "SQLGEN_YUGABYTE_DSN", false, true},
}

// dsnFor returns the DSN of e unless SQLGEN_ENGINES (comma separated, like the integration module) excludes it.
func dsnFor(e testEngine) string {
	if sel := strings.TrimSpace(os.Getenv("SQLGEN_ENGINES")); sel != "" && !slices.Contains(strings.Split(sel, ","), e.name) {
		return ""
	}
	return os.Getenv(e.env)
}

// ybTurn runs the YugabyteDB subtests one at a time: they create tables in one database, where YugabyteDB
// fails concurrent DDL ("Restart read required"), and a database per test would gain next to nothing, as
// its DDL takes seconds and dropping a database over ten.
var ybTurn sync.Mutex

func forEachEngine(t *testing.T, fn func(t *testing.T, e testEngine, db *sql.DB, plain *sql.DB)) {
	t.Helper()
	ran := false
	for _, e := range testEngines {
		dsn := dsnFor(e)
		if dsn == "" {
			continue
		}
		ran = true
		t.Run(e.name, func(t *testing.T) {
			if e.yb {
				ybTurn.Lock()
				t.Cleanup(ybTurn.Unlock) // the first cleanup, so it runs after fn's tables are dropped
			}
			db, err := pgxwire.OpenDB(dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			plain, err := sql.Open("pgx", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = plain.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := db.PingContext(ctx); err != nil {
				t.Fatalf("ping: %v", err)
			}
			fn(t, e, db, plain)
		})
	}
	if !ran {
		t.Skip("no SQLGEN_POSTGRES15_DSN / SQLGEN_POSTGRES18_DSN / SQLGEN_COCKROACH_DSN / SQLGEN_YUGABYTE_DSN configured")
	}
}

var tableSeq atomic.Int64

func newTable(t *testing.T, db *sql.DB, ddl string) string {
	t.Helper()
	name := fmt.Sprintf("pgxw_%d_%d", os.Getpid(), tableSeq.Add(1))
	if _, err := db.Exec(fmt.Sprintf(ddl, name)); err != nil {
		t.Fatalf("create table: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + name) })
	return name
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// ---- hand-written descriptors over a table (id BIGINT PRIMARY KEY, v BIGINT) ----

type kv struct {
	table               string
	upd, get, ins, many *genrt.QueryDescriptor
	cache               *genrt.StmtCache
}

func newKV(table string) *kv {
	k := &kv{table: table, cache: genrt.NewStmtCache()}
	k.upd = &genrt.QueryDescriptor{
		Name: "Upd", StmtID: 1, StmtVerb: genrt.VerbUpdate,
		StaticSQL: "UPDATE " + table + " SET v = v + $1 WHERE id = $2",
		Segments:  []string{"UPDATE " + table + " SET v = v + ", " WHERE ", "id = ", "", ""},
		Slots:     []genrt.Slot{{Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardClose}},
	}
	k.get = &genrt.QueryDescriptor{
		Name: "Get", StmtID: 2, StmtVerb: genrt.VerbSelect,
		StaticSQL:      "SELECT id, v FROM " + table + " WHERE id = $1",
		Segments:       []string{"SELECT ", " FROM " + table + " WHERE id = ", ""},
		Slots:          []genrt.Slot{{Kind: genrt.SlotSelectCols}, {Kind: genrt.SlotScalar}},
		SelectColExprs: []string{"id", "v"},
	}
	k.ins = &genrt.QueryDescriptor{
		Name: "Ins", StmtID: 3, StmtVerb: genrt.VerbInsert,
		StaticSQL: "INSERT INTO " + table + " (id, v) VALUES ($1, $2)",
		Segments:  []string{"INSERT INTO " + table + " (id, v) ", "", ", ", "", ""},
		Slots: []genrt.Slot{{Kind: genrt.SlotInsertValuesOpen}, {Kind: genrt.SlotScalar},
			{Kind: genrt.SlotScalar}, {Kind: genrt.SlotInsertValuesClose}},
	}
	k.many = &genrt.QueryDescriptor{
		Name: "All", StmtID: 4, StmtVerb: genrt.VerbSelect,
		StaticSQL:      "SELECT id, v FROM " + table + " ORDER BY id",
		Segments:       []string{"SELECT ", " FROM " + table + " ORDER BY id"},
		Slots:          []genrt.Slot{{Kind: genrt.SlotSelectCols}},
		SelectColExprs: []string{"id", "v"},
	}
	return k
}

type row struct{ ID, V int64 }

func args(vs ...any) *[]any {
	b := genrt.AcquireArgsCap(len(vs))
	*b = append(*b, vs...)
	return b
}

func (k *kv) Upd(p *genrt.Pipeline, delta, id int64) *genrt.ExecFuture {
	return p.QueueExec(1, k.upd, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, args(delta, id), nil)
}

func (k *kv) Ins(p *genrt.Pipeline, id, v int64) *genrt.ExecFuture {
	return p.QueueExec(3, k.ins, genrt.RenderInput{}, genrt.MakeVariantKey(3, 0, 0, 0), nil, args(id, v), nil)
}

func (k *kv) Get(p *genrt.Pipeline, id int64) *genrt.RowFuture[row] {
	return genrt.QueueRow[row](p, 2, k.get, genrt.RenderInput{}, genrt.MakeVariantKey(2, 0, 0, 0), nil, args(id), nil,
		func(s genrt.RowScanner, d *row) error { return s.Scan(&d.ID, &d.V) })
}

func (k *kv) All(p *genrt.Pipeline) *genrt.SliceFuture[row] {
	return genrt.QueueSlice[row](p, 4, k.many, genrt.RenderInput{}, genrt.MakeVariantKey(4, 0, 0, 0), nil, args(), nil,
		func(s genrt.RowScanner, d *row) error { return s.Scan(&d.ID, &d.V) })
}

func (k *kv) tx(ctx context.Context, db *sql.DB, txOpts *sql.TxOptions, opts []sqlgen.TxOption, build func(p *genrt.Pipeline) error) error {
	return genrt.RunPipelineTx(ctx, db, k.cache, nil, true, genrt.EnginePostgres, txOpts, opts, build)
}

func (k *kv) flush(ctx context.Context, db *sql.DB, build func(p *genrt.Pipeline)) error {
	p := genrt.NewPipeline(ctx, db, k.cache, nil, true, genrt.EnginePostgres)
	build(p)
	return p.Flush()
}

func (k *kv) rows(t *testing.T, db *sql.DB) []row {
	t.Helper()
	rs, err := db.Query("SELECT id, v FROM " + k.table + " ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []row
	for rs.Next() {
		var r row
		if err := rs.Scan(&r.ID, &r.V); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func newKVTable(t *testing.T, db *sql.DB) *kv {
	t.Helper()
	k := newKV(newTable(t, db, "CREATE TABLE %s (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"))
	t.Cleanup(func() { _ = k.cache.Close() })
	for i := 1; i <= 3; i++ {
		if _, err := db.Exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, %d)", k.table, i, i*10)); err != nil {
			t.Fatal(err)
		}
	}
	return k
}

func sameRows(t *testing.T, got, want []row) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func poolIdle(t *testing.T, db *sql.DB) {
	t.Helper()
	if st := db.Stats(); st.InUse != 0 {
		t.Fatalf("pool leak: %+v", st)
	}
	var one int
	if err := db.QueryRow("SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("database unusable after the failure: %v", err)
	}
}

// ---- tests ----

func TestPipelineTxCommitsAndDeliversResults(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		var up1, up2 *genrt.ExecFuture
		var g *genrt.RowFuture[row]
		var all *genrt.SliceFuture[row]
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			up1 = k.Upd(p, -5, 1).AssertRows(1)
			up2 = k.Upd(p, 5, 2).AssertFound()
			g = k.Get(p, 3)
			all = k.All(p)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 5}, {2, 25}, {3, 30}})
		if n, err := up1.RowsAffected(); n != 1 || err != nil {
			t.Fatalf("up1 = %d, %v", n, err)
		}
		if n, err := up2.RowsAffected(); n != 1 || err != nil {
			t.Fatalf("up2 = %d, %v", n, err)
		}
		if v, err := g.Get(); err != nil || v != (row{3, 30}) {
			t.Fatalf("Get = %v, %v", v, err)
		}
		if vs, err := all.Get(); err != nil || len(vs) != 3 {
			t.Fatalf("All = %v, %v", vs, err)
		}
		if st := k.cache.Stats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 {
			t.Fatalf("stats = %+v", st)
		}
		poolIdle(t, db)
	})
}

func TestIfElseAndAbortOverTheWire(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		var thenRes, elseRes *genrt.IfChain[*genrt.Pipeline]
		var skipped, taken *genrt.ExecFuture
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			hit, miss := k.Get(p, 1), k.Get(p, 99)
			thenRes = ifp(p, hit.Found(), func(p *genrt.Pipeline) { taken = k.Upd(p, 1, 1) }).Else(func(p *genrt.Pipeline) { skipped = k.Upd(p, 1000, 2) })
			elseRes = ifp(p, miss.Found(), func(p *genrt.Pipeline) { k.Upd(p, 1000, 3) })
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !thenRes.Taken(0) || elseRes.Taken(0) {
			t.Fatalf("taken = %v / %v", thenRes.Taken(0), elseRes.Taken(0))
		}
		if _, serr := skipped.Result(); !errors.Is(serr, sqlgen.ErrBranchNotTaken) {
			t.Fatalf("untaken branch future: err = %v, want ErrBranchNotTaken", serr)
		}
		if _, terr := taken.Result(); errors.Is(terr, sqlgen.ErrBranchNotTaken) {
			t.Fatalf("taken branch future reports ErrBranchNotTaken")
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 20}, {3, 30}})

		// An Abort in the taken branch fires on the server and rolls everything back.
		stop := errors.New("stop here")
		err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			k.Upd(p, 100, 1)
			hit := k.Get(p, 1)
			ifp(p, hit.Found(), func(p *genrt.Pipeline) { p.Abort(stop) })
			k.Upd(p, 100, 2)
			return nil
		})
		if !errors.Is(err, stop) {
			t.Fatalf("err = %v, want the abort error", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 20}, {3, 30}})
		poolIdle(t, db)
	})
}

// Several conditions over one future are each recorded by the server and read back, so the branch gates
// of the second If are evaluated by the server like the first one's.
func TestSeveralConditionsOverOneFuture(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		var first, second, third *genrt.IfChain[*genrt.Pipeline]
		var skipped *genrt.ExecFuture
		err := k.tx(ctxT(t), db, nil, nil, func(p *genrt.Pipeline) error {
			hit := k.Get(p, 1)
			first = ifp(p, hit.Found(), func(p *genrt.Pipeline) { k.Upd(p, 1, 1) })
			second = ifp(p, hit.NotFound(), func(p *genrt.Pipeline) { skipped = k.Upd(p, 1000, 2) }).Else(func(p *genrt.Pipeline) { k.Upd(p, 7, 3) })
			third = ifp(p, hit.RowsGe(1), func(p *genrt.Pipeline) { k.Upd(p, 3, 2) })
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, serr := skipped.Result(); !first.Taken(0) || second.Taken(0) || !third.Taken(0) || !errors.Is(serr, sqlgen.ErrBranchNotTaken) {
			t.Fatalf("taken = %v %v %v, skipped err = %v", first.Taken(0), second.Taken(0), third.Taken(0), serr)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 23}, {3, 37}})
	})
}

func TestAssertionAndServerErrorsRollBackAndKeepTheConnectionClean(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		db.SetMaxOpenConns(2)
		before := db.Stats().OpenConnections

		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			k.Upd(p, 1, 1).AssertRows(1)
			k.Upd(p, 1, 99).AssertRows(1) // no such row
			k.Upd(p, 1, 2)
			return nil
		})
		var ae *sqlgen.AssertionError
		if !errors.Is(err, sqlgen.ErrAssertionFailed) || !errors.As(err, &ae) || ae.Statement != "Upd" || ae.Want != 1 {
			t.Fatalf("err = %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}})

		// a server error in the middle of the batch (duplicate key) is reported as the server error
		err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			k.Upd(p, 1, 1)
			k.Ins(p, 1, 0) // duplicate primary key
			k.Upd(p, 1, 2)
			return nil
		})
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("err = %v, want unique violation", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}})

		// the failed transaction was rolled back and the very same connections still work
		if after := db.Stats().OpenConnections; after > before+1 {
			t.Fatalf("connections: %d -> %d", before, after)
		}
		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 7, 1).AssertFound(); return nil }); err != nil {
			t.Fatalf("pipeline after failures: %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 17}, {2, 20}, {3, 30}})
		poolIdle(t, db)
	})
}

func TestStandaloneFlushIsAtomic(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		if err := k.flush(ctx, db, func(p *genrt.Pipeline) { k.Upd(p, 1, 1); k.Upd(p, 1, 2) }); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 21}, {3, 30}})
		err := k.flush(ctx, db, func(p *genrt.Pipeline) { k.Upd(p, 1, 1); k.Ins(p, 2, 0); k.Upd(p, 1, 3) })
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("err = %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 21}, {3, 30}})
		if st := k.cache.Stats(); st.WirePipelines != 2 || st.SequentialPipelines != 0 {
			t.Fatalf("stats = %+v", st)
		}
		poolIdle(t, db)
	})
}

// The answers of a batch are read once it is complete: when reading one into Go fails after the batch's
// own COMMIT answered, the writes are durable and the error says so (ErrCommittedResultUnreadable, not
// ErrCommitOutcomeUnknown, never retried). The sequential path reads it before COMMIT and rolls back (DOCS, Known
// divergences); in a user-managed transaction the plain error is returned and the caller decides.
func TestCommittedBatchWithAnUnreadableResult(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		decode := errors.New("decode failed")
		scans := 0
		bad := func(p *genrt.Pipeline) *genrt.RowFuture[row] {
			return genrt.QueueRow[row](p, 2, k.get, genrt.RenderInput{}, genrt.MakeVariantKey(2, 0, 0, 0), nil, args(int64(1)), nil,
				func(genrt.RowScanner, *row) error { scans++; return decode })
		}
		err := k.tx(ctx, db, nil, []sqlgen.TxOption{sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 3})}, func(p *genrt.Pipeline) error {
			k.Upd(p, 1, 2)
			bad(p)
			return nil
		})
		if !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, decode) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || scans != 1 {
			t.Fatalf("PipelineTx: err = %v, %d scans", err, scans)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 21}, {3, 30}})
		if err := k.flush(ctx, db, func(p *genrt.Pipeline) { k.Upd(p, 1, 2); bad(p) }); !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, decode) {
			t.Fatalf("Flush: err = %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 22}, {3, 30}})

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		p := genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EnginePostgres)
		k.Upd(p, 1, 2)
		bad(p)
		if err := p.Flush(); !errors.Is(err, decode) || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) {
			t.Fatalf("user tx: err = %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 22}, {3, 30}})

		// the sequential path (plain pgx) reads the result before COMMIT: it rolls back
		if err := k.tx(ctx, plain, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 2); bad(p); return nil }); !errors.Is(err, decode) || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) {
			t.Fatalf("sequential: err = %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 22}, {3, 30}})
		poolIdle(t, db)
	})
}

func TestUserManagedTransactionFlushesOpsInOneBatch(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		tc := genrt.NewTxStmtCache(tx)
		p := genrt.NewPipeline(ctx, db, k.cache, tc, true, genrt.EnginePostgres)
		k.Upd(p, 1, 1)
		g := k.Get(p, 1)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		if v, _ := g.Get(); v != (row{1, 11}) {
			t.Fatalf("Get inside the tx = %v", v)
		}
		if !e.crdb { // CockroachDB readers block on the writer's intent instead of reading the old value
			sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}}) // not visible before commit
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 20}, {3, 30}})
		if st := k.cache.Stats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 {
			t.Fatalf("stats = %+v", st)
		}

		// a failing batch inside a user transaction leaves rollback to the caller
		tx, err = db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		p = genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EnginePostgres)
		k.Ins(p, 1, 0)
		if err := p.Flush(); err == nil {
			t.Fatal("expected a unique violation")
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		poolIdle(t, db)
	})
}

// A failed assertion or Abort on a transaction the caller began leaves it usable: the work before the
// failing operation stays, the failing operation and everything after it have no effect, nothing leaks.
func TestUserManagedTransactionSurvivesAGuardFailure(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		abortErr := errors.New("stop")
		for _, tc := range []struct {
			name  string
			build func(p *genrt.Pipeline)
			check func(err error) bool
			want  []row // committed state: the work before the failing operation + the caller's own update
		}{
			{"assertion", func(p *genrt.Pipeline) {
				k.Upd(p, 1, 1).AssertRows(1)
				k.Upd(p, 5, 2)
				k.Upd(p, 1, 404).AssertRows(1) // fails
				k.Upd(p, 1000, 3)
			}, func(err error) bool { return errors.Is(err, sqlgen.ErrAssertionFailed) }, []row{{1, 11}, {2, 25}, {3, 130}}},
			{"abort", func(p *genrt.Pipeline) {
				k.Upd(p, 1, 1).AssertRows(1)
				g := k.Get(p, 1)
				ifp(p, g.Found(), func(p *genrt.Pipeline) { p.Abort(abortErr) })
				k.Upd(p, 1000, 3)
			}, func(err error) bool { return errors.Is(err, abortErr) }, []row{{1, 11}, {2, 20}, {3, 130}}},
		} {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			p := genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EnginePostgres)
			tc.build(p)
			if err := p.Flush(); !tc.check(err) {
				t.Fatalf("%s: Flush = %v", tc.name, err)
			}
			// the transaction is alive: more work, then commit
			if _, err := tx.ExecContext(ctx, "UPDATE "+k.table+" SET v = v + 100 WHERE id = 3"); err != nil {
				t.Fatalf("%s: the transaction is unusable after the failure: %v", tc.name, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("%s: commit: %v", tc.name, err)
			}
			sameRows(t, k.rows(t, plain), tc.want)
			poolIdle(t, db)
			// reset for the next case
			if _, err := db.Exec("UPDATE " + k.table + " SET v = id * 10"); err != nil {
				t.Fatal(err)
			}
		}
		// a database error is NOT a guard failure and leaves the transaction aborted
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		p := genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EnginePostgres)
		k.Upd(p, 1, 1).AssertRows(1)
		k.Ins(p, 1, 0).AssertRows(1) // unique violation raised by the caller's own statement
		var pgErr *pgconn.PgError
		if err := p.Flush(); !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("Flush = %v", err)
		}
		if _, err := tx.ExecContext(ctx, "SELECT 1"); err == nil {
			t.Fatal("the transaction is usable after a database error: only guard failures are rolled back to a savepoint")
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		poolIdle(t, db)
	})
}

func TestCommitTimeErrorsAreMarkedAndReusable(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		if e.crdb {
			t.Skip("CockroachDB has no deferred constraints; commit-time restarts are covered by the contention test")
		}
		// a deferred unique constraint fails at COMMIT; YugabyteDB has no deferrable unique constraints, but
		// deferred foreign keys (a missing parent row fails at COMMIT too)
		var table string
		wantCode, wantRows := "23505", 1
		if e.yb {
			parent := newTable(t, db, "CREATE TABLE %s (id BIGINT PRIMARY KEY)")
			table = newTable(t, db, "CREATE TABLE %s (id BIGINT, CONSTRAINT %[1]s_fk FOREIGN KEY (id) REFERENCES "+parent+" (id) DEFERRABLE INITIALLY DEFERRED)")
			wantCode, wantRows = "23503", 0
		} else {
			table = newTable(t, db, "CREATE TABLE %s (id BIGINT, CONSTRAINT %[1]s_u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)")
			if _, err := db.Exec("INSERT INTO " + table + " VALUES (1)"); err != nil {
				t.Fatal(err)
			}
		}
		desc := &genrt.QueryDescriptor{
			Name: "DupInsert", StmtID: 9, StmtVerb: genrt.VerbInsert,
			StaticSQL: "INSERT INTO " + table + " (id) VALUES ($1)",
			Segments:  []string{"INSERT INTO " + table + " (id) ", "", "", ""},
			Slots:     []genrt.Slot{{Kind: genrt.SlotInsertValuesOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotInsertValuesClose}},
		}
		cache := genrt.NewStmtCache()
		defer cache.Close()
		attempts := 0
		err := genrt.RunPipelineTx(ctxT(t), db, cache, nil, true, genrt.EnginePostgres, nil,
			[]sqlgen.TxOption{sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 3, BaseDelay: time.Millisecond})},
			func(p *genrt.Pipeline) error {
				attempts++
				p.QueueExec(9, desc, genrt.RenderInput{}, genrt.MakeVariantKey(9, 0, 0, 0), nil, args(int64(1)), nil)
				return nil
			})
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != wantCode {
			t.Fatalf("err = %v, want the deferred constraint violation (%s)", err, wantCode)
		}
		if errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) {
			t.Fatalf("the server refused the COMMIT: the outcome is known, err = %v", err)
		}
		if attempts != 1 {
			t.Fatalf("a permanent commit error was retried %d times", attempts)
		}
		var n int
		if err := plain.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil || n != wantRows {
			t.Fatalf("count = %d, %v", n, err)
		}
		poolIdle(t, db)
	})
}

func TestTransactionOptions(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		err := k.tx(ctx, db, &sql.TxOptions{ReadOnly: true}, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "25006" {
			t.Fatalf("a write in a read-only transaction: err = %v", err)
		}
		if err := k.tx(ctx, db, &sql.TxOptions{ReadOnly: true}, nil, func(p *genrt.Pipeline) error { k.Get(p, 1); return nil }); err != nil {
			t.Fatal(err)
		}
		for _, lvl := range []sql.IsolationLevel{sql.LevelReadUncommitted, sql.LevelReadCommitted, sql.LevelRepeatableRead, sql.LevelSnapshot, sql.LevelSerializable} {
			if err := k.tx(ctx, db, &sql.TxOptions{Isolation: lvl}, nil, func(p *genrt.Pipeline) error { k.Get(p, 1); return nil }); err != nil {
				t.Fatalf("isolation %v: %v", lvl, err)
			}
		}
		err = k.tx(ctx, db, &sql.TxOptions{Isolation: sql.LevelLinearizable}, nil, func(p *genrt.Pipeline) error { k.Get(p, 1); return nil })
		if err == nil {
			t.Fatal("an isolation level PostgreSQL does not have must be rejected")
		}
		poolIdle(t, db)
	})
}

func TestCanceledContextDiscardsTheConnection(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
		// a context that dies while the batch is in flight: canceled as soon as the batch has been written (a
		// timer could expire before a connection is even there)
		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		cfg, err := pgx.ParseConfig(dsnFor(e))
		if err != nil {
			t.Fatal(err)
		}
		cfg.TLSConfig, cfg.Fallbacks = nil, nil // the hook reads the batch off the wire
		var written atomic.Bool
		cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return onWrite{c, []byte("pg_sleep"), func() { written.Store(true); cancel2() }}, nil
		}
		cdb := sql.OpenDB(pgxwire.Connector(cfg))
		defer cdb.Close()
		touch := func(p *genrt.Pipeline) error { k.Upd(p, 0, 1); return nil }
		for range 2 { // the update is prepared on the connection, and sent prepared in the batch cut off
			if err := k.tx(context.Background(), cdb, nil, nil, touch); err != nil {
				t.Fatal(err)
			}
		}
		err = k.tx(ctx2, cdb, nil, nil, func(p *genrt.Pipeline) error {
			_ = touch(p)
			p.QueueExec(5, sleepDesc(), genrt.RenderInput{}, genrt.MakeVariantKey(5, 0, 0, 0), nil, args(), nil)
			return nil
		})
		if !written.Load() || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected the in-flight batch to be canceled: written = %v, err = %v", written.Load(), err)
		}
		if !errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) {
			t.Fatalf("a batch carrying its COMMIT was cut off: the outcome is unknown, err = %v", err)
		}
		poolIdle(t, cdb)
		poolIdle(t, db)
		// the connection went with its prepared statements: the next one prepares the update afresh
		if err := k.tx(context.Background(), cdb, nil, nil, touch); err != nil {
			t.Fatal(err)
		}
		if held := checkPrepared(t, ctxT(t), cdb, 256); len(held) != heldOn(e, 1) {
			t.Fatalf("the new connection holds %v", held)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}})
	})
}

// onWrite is a network connection that calls fn after each write of data containing mark.
type onWrite struct {
	net.Conn
	mark []byte
	fn   func()
}

func (c onWrite) Write(p []byte) (int, error) {
	found := bytes.Contains(p, c.mark)
	n, err := c.Conn.Write(p)
	if found {
		c.fn()
	}
	return n, err
}

func sleepDesc() *genrt.QueryDescriptor {
	return &genrt.QueryDescriptor{
		Name: "Sleep", StmtID: 5, StmtVerb: genrt.VerbSelect,
		StaticSQL: "SELECT pg_sleep(5)::text",
		Segments:  []string{"SELECT pg_sleep(5)::text"},
	}
}

func TestRawConnectionContract(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		err = conn.Raw(func(dc any) error {
			wp, ok := dc.(wire.Pipeliner)
			wtp, ok2 := dc.(wire.TxPipeliner)
			if !ok || !ok2 {
				return errors.New("pgxwire connections must implement both wire interfaces")
			}
			// unsupported isolation is rejected before anything is sent
			if err := wtp.ExecTxPipeline(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}, nil); err == nil {
				return errors.New("expected an unsupported-isolation error")
			}
			// an argument pgx cannot encode fails before anything is sent, in both entry points
			ops := []genrt.PipelineOp{{
				SQL:        "UPDATE " + k.table + " SET v = v + $1 WHERE id = $2",
				Args:       []any{make(chan int), int64(1)},
				Decorators: genrt.OpDecorators{AssertRows: -1},
			}}
			if err := wtp.ExecTxPipeline(ctx, nil, ops); err == nil {
				return errors.New("expected an encoding error")
			}
			if err := wp.ExecPipeline(ctx, ops); err == nil {
				return errors.New("expected an encoding error")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		// the connection is still perfectly usable
		var n int
		if err := conn.QueryRowContext(ctx, "SELECT 1").Scan(&n); err != nil || n != 1 {
			t.Fatalf("%d, %v", n, err)
		}
	})
}

func TestConnectorOptionsAndOpenDBErrors(t *testing.T) {
	t.Parallel()
	if _, err := pgxwire.OpenDB("postgres://%zz"); err == nil {
		t.Fatal("expected a parse error")
	}
	cfg, err := pgx.ParseConfig("postgres://u@127.0.0.1:1/db?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	var called atomic.Bool
	before := stdlib.OptionBeforeConnect(func(context.Context, *pgx.ConnConfig) error {
		called.Store(true)
		return nil
	})
	c := pgxwire.Connector(cfg, pgxwire.WithStdlib(before))
	if c.Driver() == nil {
		t.Fatal("Driver() must not be nil")
	}
	if _, err := c.Connect(context.Background()); err == nil {
		t.Fatal("nothing listens on port 1")
	}
	if !called.Load() {
		t.Fatal("stdlib options must be forwarded")
	}
	var _ driver.Connector = c
}

// ifp is the generated Pipeline.If for tests that queue on a *genrt.Pipeline directly.
func ifp(p *genrt.Pipeline, cond genrt.PipelineCond, fn func(*genrt.Pipeline)) *genrt.IfChain[*genrt.Pipeline] {
	return genrt.If(p, cond, fn, func(h *genrt.Pipeline) *genrt.Pipeline { return h })
}
