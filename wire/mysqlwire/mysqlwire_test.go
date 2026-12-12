package mysqlwire_test

// These tests run against real MySQL-protocol servers and are skipped when no DSN is configured:
//
//	. ../../scripts/engines-env.sh && go test -race ./...
//
// They drive genrt.Pipeline directly with hand-written descriptors (the integration module covers the
// generated-code path and the wire-vs-sequential differential on top of this driver). internal_test.go
// covers the error paths that need a scripted server.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
	"github.com/CAFxX/sqlgen/wire/mysqlwire"
)

type testEngine struct {
	name, env string
	maria     bool
	tidb      bool
	dsn       string
}

var testEngines = []testEngine{
	{name: "mysql84", env: "SQLGEN_MYSQL84_DSN"},
	{name: "mysql97", env: "SQLGEN_MYSQL97_DSN"},
	{name: "mariadb1011", env: "SQLGEN_MARIADB1011_DSN", maria: true},
	{name: "mariadb123", env: "SQLGEN_MARIADB123_DSN", maria: true},
	{name: "tidb", env: "SQLGEN_TIDB_DSN", tidb: true},
}

// dsnFor returns the DSN of e unless SQLGEN_ENGINES (comma separated, like the integration module) excludes it.
func dsnFor(e testEngine) string {
	if sel := strings.TrimSpace(os.Getenv("SQLGEN_ENGINES")); sel != "" && !slices.Contains(strings.Split(sel, ","), e.name) {
		return ""
	}
	return os.Getenv(e.env)
}

// forEachEngine runs fn on every engine configured, twice: on a pool as OpenDB opens it, and (as <engine>-prepared) on
// one whose batches run every operation as a statement prepared on the connection (mysqlwire.OpenDBPreparing). The
// tests expect the same of both: that is the differential test of prepared statements against literal ones.
func forEachEngine(t *testing.T, fn func(t *testing.T, e testEngine, db *sql.DB, plain *sql.DB)) {
	t.Helper()
	ran := false
	for _, e := range testEngines {
		e.dsn = dsnFor(e)
		if e.dsn == "" {
			continue
		}
		ran = true
		for _, prepared := range []bool{false, true} {
			forEngine(t, e, prepared, fn)
		}
	}
	if !ran {
		t.Skip("no SQLGEN_MYSQL84_DSN / SQLGEN_MYSQL97_DSN / SQLGEN_MARIADB1011_DSN / SQLGEN_MARIADB123_DSN / SQLGEN_TIDB_DSN configured")
	}
}

func forEngine(t *testing.T, e testEngine, prepared bool, fn func(t *testing.T, e testEngine, db, plain *sql.DB)) {
	t.Helper()
	name := e.name
	if prepared {
		name += "-prepared"
	}
	t.Run(name, func(t *testing.T) {
		db, err := mysqlwire.OpenDB(e.dsn)
		if prepared {
			db, _, err = mysqlwire.OpenDBPreparing(e.dsn, 256)
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		plain, err := sql.Open("mysql", e.dsn)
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

var tableSeq atomic.Int64

func newTable(t *testing.T, db *sql.DB, ddl string) string {
	t.Helper()
	name := fmt.Sprintf("mysqlw_%d_%d", os.Getpid(), tableSeq.Add(1))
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

// ---- hand-written descriptors over a table (id BIGINT PRIMARY KEY, v BIGINT, ts DATETIME(6)) ----

type kv struct {
	table                      string
	upd, get, ins, many, setTS *genrt.QueryDescriptor
	cache                      *genrt.StmtCache
}

func newKV(table string) *kv {
	k := &kv{table: table, cache: genrt.NewStmtCache()}
	k.upd = &genrt.QueryDescriptor{
		Name: "Upd", StmtID: 1, StmtVerb: genrt.VerbUpdate,
		StaticSQL: "UPDATE " + table + " SET v = v + ? WHERE id = ?",
		Segments:  []string{"UPDATE " + table + " SET v = v + ", " WHERE ", "id = ", "", ""},
		Slots:     []genrt.Slot{{Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardClose}},
	}
	k.get = &genrt.QueryDescriptor{
		Name: "Get", StmtID: 2, StmtVerb: genrt.VerbSelect,
		StaticSQL:      "SELECT id, v FROM " + table + " WHERE id = ?",
		Segments:       []string{"SELECT ", " ", "FROM " + table + " WHERE id = ", "", ""},
		Slots:          []genrt.Slot{{Kind: genrt.SlotSelectCols}, {Kind: genrt.SlotColPreds}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotSelectGuardHaving}},
		SelectColExprs: []string{"id", "v"},
	}
	k.ins = &genrt.QueryDescriptor{
		Name: "Ins", StmtID: 3, StmtVerb: genrt.VerbInsert,
		StaticSQL: "INSERT INTO " + table + " (id, v) VALUES (?, ?)",
		Segments:  []string{"INSERT INTO " + table + " (id, v) ", "", ", ", "", ""},
		Slots:     []genrt.Slot{{Kind: genrt.SlotInsertValuesOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotInsertValuesClose}},
	}
	k.many = &genrt.QueryDescriptor{
		Name: "All", StmtID: 4, StmtVerb: genrt.VerbSelect,
		StaticSQL:      "SELECT id, v FROM " + table + " ORDER BY id",
		Segments:       []string{"SELECT ", " FROM " + table + " ORDER BY id"},
		Slots:          []genrt.Slot{{Kind: genrt.SlotSelectCols}},
		SelectColExprs: []string{"id", "v"},
	}
	k.setTS = &genrt.QueryDescriptor{
		Name: "SetTS", StmtID: 5, StmtVerb: genrt.VerbUpdate,
		StaticSQL: "UPDATE " + table + " SET ts = ? WHERE id = ?",
		Segments:  []string{"UPDATE " + table + " SET ts = ", " WHERE ", "id = ", "", ""},
		Slots:     []genrt.Slot{{Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardClose}},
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

// UpdAny is Upd with arbitrary argument values.
func (k *kv) UpdAny(p *genrt.Pipeline, delta, id any) *genrt.ExecFuture {
	return p.QueueExec(1, k.upd, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, args(delta, id), nil)
}

func (k *kv) Ins(p *genrt.Pipeline, id, v int64) *genrt.ExecFuture {
	return p.QueueExec(3, k.ins, genrt.RenderInput{}, genrt.MakeVariantKey(3, 0, 0, 0), nil, args(id, v), nil)
}

func (k *kv) SetTS(p *genrt.Pipeline, ts time.Time, id int64) *genrt.ExecFuture {
	return p.QueueExec(5, k.setTS, genrt.RenderInput{}, genrt.MakeVariantKey(5, 0, 0, 0), nil, args(ts, id), nil)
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
	return genrt.RunPipelineTx(ctx, db, k.cache, nil, true, genrt.EngineMySQL, txOpts, opts, build)
}

func (k *kv) flush(ctx context.Context, db *sql.DB, build func(p *genrt.Pipeline)) error {
	p := genrt.NewPipeline(ctx, db, k.cache, nil, true, genrt.EngineMySQL)
	build(p)
	return p.Flush()
}

// fresh returns a copy of k with its own statement cache, so that CacheStats of one pool can be told from
// another's.
func (k *kv) fresh(t *testing.T) *kv {
	t.Helper()
	c := *k
	c.cache = genrt.NewStmtCache()
	t.Cleanup(func() { _ = c.cache.Close() })
	return &c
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
	k := newKV(newTable(t, db, "CREATE TABLE %s (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, ts DATETIME(6) NULL) ENGINE=InnoDB"))
	t.Cleanup(func() { _ = k.cache.Close() })
	for i := 1; i <= 3; i++ {
		if _, err := db.Exec(fmt.Sprintf("INSERT INTO %s (id, v) VALUES (%d, %d)", k.table, i, i*10)); err != nil {
			t.Fatal(err)
		}
	}
	return k
}

var orig = []row{{1, 10}, {2, 20}, {3, 30}}

func sameRows(t *testing.T, got, want []row) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func stats(t *testing.T, k *kv, wire, seq uint64) {
	t.Helper()
	if st := k.cache.Stats(); st.WirePipelines != wire || st.SequentialPipelines != seq {
		t.Fatalf("stats = wire %d / sequential %d, want %d / %d", st.WirePipelines, st.SequentialPipelines, wire, seq)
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

// onSession runs query on the pooled connection that ran the last pipeline of db and returns its first row. The
// tests that use it run everything on db one at a time, so the pool hands back that connection (database/sql reuses
// the most recently returned idle connection).
func onSession(t *testing.T, db *sql.DB, query string) (row []string, err error) {
	t.Helper()
	rows, err := db.QueryContext(ctxT(t), query)
	if err != nil {
		return nil, err
	}
	cols, err := rows.Columns()
	if err == nil && rows.Next() {
		row = make([]string, len(cols))
		dest := make([]any, len(cols))
		for i := range row {
			dest[i] = &row[i]
		}
		err = rows.Scan(dest...)
	}
	return row, errors.Join(err, rows.Err(), rows.Close())
}

// sessionID is the CONNECTION_ID() of the session the batches of db run on (see onSession).
func sessionID(t *testing.T, db *sql.DB) string {
	t.Helper()
	row, err := onSession(t, db, "SELECT CONNECTION_ID()")
	if err != nil || len(row) != 1 {
		t.Fatalf("CONNECTION_ID() = %v, %v", row, err)
	}
	return row[0]
}

// sessionClean checks that the session the batches of db run on (see onSession) is clean: no sqlgen_s prepared
// statement is left (a DEALLOCATE of an unknown statement is error 1243; TiDB: 8111) and no transaction is open
// (SET TRANSACTION is refused inside one with error 1568; unlike information_schema.innodb_trx, the answer is not a
// cache). TiDB accepts it there, and lists open transactions in a table of its own.
func sessionClean(t *testing.T, e testEngine, db *sql.DB) {
	t.Helper()
	_, err := onSession(t, db, "DEALLOCATE PREPARE sqlgen_s")
	var me *mysql.MySQLError
	if !errors.As(err, &me) || (me.Number != 1243 && me.Number != 8111) {
		t.Fatalf("a prepared statement leaked on the session (DEALLOCATE: %v)", err)
	}
	if !e.tidb {
		if _, err := onSession(t, db, "SET TRANSACTION READ WRITE"); err != nil {
			t.Fatalf("a transaction was left open on the session: %v", err)
		}
		return
	}
	row, err := onSession(t, db,
		"SELECT COUNT(*) FROM information_schema.tidb_trx WHERE session_id = CONNECTION_ID()")
	if err != nil || len(row) != 1 || row[0] != "0" {
		t.Fatalf("open transactions of the session = %v, %v", row, err)
	}
}

// waitSessionGone waits until the server has ended session id: whatever it was running is over, committed or
// rolled back.
func waitSessionGone(t *testing.T, plain *sql.DB, id string) {
	t.Helper()
	ctx := ctxT(t)
	// MySQL 9's information_schema.processlist fails (error 3854) while any session of the server runs text that
	// is not valid UTF-8, which another test process may be doing on a shared server; MariaDB and TiDB have no
	// performance_schema.processlist.
	table := "information_schema.PROCESSLIST"
	var version string
	if err := plain.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if v := strings.ToLower(version); !strings.Contains(v, "mariadb") && !strings.Contains(v, "tidb") {
		table = "performance_schema.processlist"
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		var n int
		if err := plain.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE ID = ?", id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("session %s is still open", id)
		}
	}
}

func mysqlNumber(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

// ---- tests ----

func TestPipelineTxAndFlushRunOnTheWire(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		var up1, up2, noop *genrt.ExecFuture
		var g, miss *genrt.RowFuture[row]
		var all *genrt.SliceFuture[row]
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			up1 = k.Upd(p, -5, 1).AssertRows(1)
			up2 = k.Upd(p, 5, 2).AssertFound()
			noop = k.Upd(p, 5, 99) // matches nothing
			g = k.Get(p, 3)
			miss = k.Get(p, 99)
			all = k.All(p)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 5}, {2, 25}, {3, 30}})
		for i, f := range []*genrt.ExecFuture{up1, up2} {
			if n, err := f.RowsAffected(); n != 1 || err != nil {
				t.Fatalf("up%d = %d, %v", i+1, n, err)
			}
		}
		if n, err := noop.RowsAffected(); n != 0 || err != nil {
			t.Fatalf("noop = %d, %v", n, err)
		}
		if v, err := g.Get(); err != nil || v != (row{3, 30}) {
			t.Fatalf("Get = %v, %v", v, err)
		}
		if _, err := miss.Get(); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("Get(missing) = %v, want sql.ErrNoRows", err)
		}
		// the select ran after the updates of the same batch and sees them
		if vs, err := all.Get(); err != nil || !reflect.DeepEqual(vs, []row{{1, 5}, {2, 25}, {3, 30}}) {
			t.Fatalf("All = %v, %v", vs, err)
		}
		stats(t, k, 1, 0)

		// a standalone flush is atomic and on the wire too
		if err := k.flush(ctx, db, func(p *genrt.Pipeline) { k.Upd(p, 1, 1); k.Upd(p, 1, 2) }); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 6}, {2, 26}, {3, 30}})
		err = k.flush(ctx, db, func(p *genrt.Pipeline) { k.Upd(p, 1, 1); k.Ins(p, 2, 0); k.Upd(p, 1, 3) })
		if mysqlNumber(err) != 1062 {
			t.Fatalf("err = %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 6}, {2, 26}, {3, 30}})
		stats(t, k, 3, 0)

		// the session is clean for the next pipeline (user variables are overwritten, not inherited)
		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 3).AssertFound(); return nil }); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 6}, {2, 26}, {3, 31}})
		poolIdle(t, db)
	})
}

func TestAssertionFailureRollsBackAndKeepsTheConnectionClean(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)

		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Get(p, 1); return nil }); err != nil {
			t.Fatal(err)
		}
		session := sessionID(t, db)
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			k.Upd(p, 1, 1).AssertRows(1)
			k.Upd(p, 1, 99).AssertRows(1) // no such row
			k.Upd(p, 1, 2)
			return nil
		})
		var ae *sqlgen.AssertionError
		if !errors.Is(err, sqlgen.ErrAssertionFailed) || !errors.As(err, &ae) {
			t.Fatalf("err = %v", err)
		}
		if ae.Statement != "Upd" || ae.Want != 1 || ae.Got != 0 || !ae.GotKnown {
			t.Fatalf("assertion = %+v", *ae)
		}
		sameRows(t, k.rows(t, plain), orig)
		stats(t, k, 2, 0)

		// the session that ran the batch is clean (no open transaction, no prepared statement) and is
		// reused: the failure did not cost the connection
		sessionClean(t, e, db)
		if err := db.Ping(); err != nil {
			t.Fatal(err)
		}
		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 7, 1).AssertFound(); return nil }); err != nil {
			t.Fatalf("pipeline after the failure: %v", err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 17}, {2, 20}, {3, 30}})

		// a failed assertion on a flush of a read (select with an assertion) names the select
		err = k.flush(ctx, db, func(p *genrt.Pipeline) { k.Get(p, 99).AssertFound() })
		if !errors.As(err, &ae) || ae.Statement != "Get" {
			t.Fatalf("err = %v", err)
		}
		stats(t, k, 4, 0)
		sessionClean(t, e, db)
		if got := sessionID(t, db); got != session {
			t.Fatalf("the batches moved from session %s to %s", session, got)
		}
		poolIdle(t, db)

		// closing the pool ends the server session
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = plain.Exec("DROP TABLE IF EXISTS " + k.table) }) // db can no longer drop it
		waitSessionGone(t, plain, session)
	})
}

func TestAbortAndConditionsOverTheWire(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)

		// If/Else on rows found, with the skipped branch inert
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
		_, skippedErr := skipped.Result()
		_, takenErr := taken.Result()
		if !thenRes.Taken(0) || elseRes.Taken(0) || !errors.Is(skippedErr, sqlgen.ErrBranchNotTaken) || errors.Is(takenErr, sqlgen.ErrBranchNotTaken) {
			t.Fatalf("taken = %v / %v, branch errors = %v / %v", thenRes.Taken(0), elseRes.Taken(0), skippedErr, takenErr)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 20}, {3, 30}})

		// conditions on RowsAffected of an exec and on several reads of one future
		var c1, c2, c3 *genrt.IfChain[*genrt.Pipeline]
		err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			up := k.Upd(p, 1, 1)
			c1 = ifp(p, up.RowsEq(1), func(p *genrt.Pipeline) { k.Upd(p, 1, 2) }).Else(func(p *genrt.Pipeline) { k.Upd(p, 1000, 2) })
			c2 = ifp(p, up.RowsGt(1).Or(up.NotFound()), func(p *genrt.Pipeline) { k.Upd(p, 1000, 2) }).Else(func(p *genrt.Pipeline) { k.Upd(p, 1, 3) })
			hit := k.Get(p, 1)
			c3 = ifp(p, hit.RowsGe(1).And(hit.RowsLe(1)).And(hit.RowsLt(2)), func(p *genrt.Pipeline) { k.Upd(p, 3, 3) })
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !c1.Taken(0) || c2.Taken(0) || !c3.Taken(0) {
			t.Fatalf("taken = %v %v %v", c1.Taken(0), c2.Taken(0), c3.Taken(0))
		}
		sameRows(t, k.rows(t, plain), []row{{1, 12}, {2, 21}, {3, 34}})

		// A condition on a column (the select runs once; the column is folded into a session variable) and a
		// compound condition over two operations
		var w1, w2, w3 *genrt.IfChain[*genrt.Pipeline]
		err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			a, b := k.Get(p, 1), k.Get(p, 2)
			w1 = ifp(p, a.CondOf(k.get, "v > 10"), func(p *genrt.Pipeline) { k.Upd(p, 100, 1) })
			w2 = ifp(p, a.Found().And(b.CondOf(k.get, "v >= 1000")), func(p *genrt.Pipeline) { k.Upd(p, 1000, 2) }).Else(func(p *genrt.Pipeline) { k.Upd(p, 7, 2) })
			w3 = ifp(p, a.NotFound().Or(b.CondOf(k.get, "v = 28")).Not(), func(p *genrt.Pipeline) { k.Upd(p, 11, 3) })
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !w1.Taken(0) || w2.Taken(0) || !w3.Taken(0) {
			t.Fatalf("taken = %v %v %v", w1.Taken(0), w2.Taken(0), w3.Taken(0))
		}
		sameRows(t, k.rows(t, plain), []row{{1, 112}, {2, 28}, {3, 45}})

		// Abort in an untaken branch is inert
		stop := errors.New("stop here")
		err = k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			k.Upd(p, 1, 1)
			miss := k.Get(p, 99)
			ifp(p, miss.Found(), func(p *genrt.Pipeline) { p.Abort(stop) })
			k.Upd(p, 1, 2)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 113}, {2, 29}, {3, 45}})

		// Abort in the taken branch returns the caller's error and rolls everything back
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
		sameRows(t, k.rows(t, plain), []row{{1, 113}, {2, 29}, {3, 45}})
		stats(t, k, 5, 0)
		sessionClean(t, e, db)
		poolIdle(t, db)
	})
}

func TestServerErrorMidBatchRollsBackAndIsAttributed(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		session := ""
		for _, withGuard := range []bool{false, true} { // the guard makes the batch end through a prepared COMMIT
			var failing *genrt.ExecFuture
			err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
				f := k.Upd(p, 1, 1)
				if withGuard {
					f.AssertRows(1)
				}
				failing = k.Ins(p, 1, 0) // duplicate primary key
				k.Upd(p, 1, 2)
				return nil
			})
			var me *mysql.MySQLError
			if !errors.As(err, &me) || me.Number != 1062 {
				t.Fatalf("withGuard=%v: err = %v, want *mysql.MySQLError 1062", withGuard, err)
			}
			if errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) {
				t.Fatalf("a failed statement precedes the COMMIT: err = %v", err)
			}
			_ = failing
			sameRows(t, k.rows(t, plain), orig)
			// rolled back and recovered on the same session: clean, and kept for the next batch
			// (with the guard the recovery deallocates sqlgen_s, which is not there: error 1243, on TiDB 8111;
			// either must leave the position known and the connection open)
			sessionClean(t, e, db)
			if id := sessionID(t, db); session == "" {
				session = id
			} else if id != session {
				t.Fatalf("the batches moved from session %s to %s", session, id)
			}
			poolIdle(t, db)
		}
		stats(t, k, 2, 0)

		// the first statement failing and a bad statement text are server errors too
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Ins(p, 3, 0); return nil })
		if mysqlNumber(err) != 1062 {
			t.Fatalf("err = %v", err)
		}
		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1).AssertFound(); return nil }); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 20}, {3, 30}})

		// retries: a permanent error is not retried
		attempts := 0
		err = k.tx(ctx, db, nil, []sqlgen.TxOption{sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 3, BaseDelay: time.Millisecond})}, func(p *genrt.Pipeline) error {
			attempts++
			k.Ins(p, 3, 0)
			return nil
		})
		if mysqlNumber(err) != 1062 || attempts != 1 {
			t.Fatalf("err = %v after %d attempts", err, attempts)
		}
		poolIdle(t, db)
	})
}

// A pipeline in a transaction the caller began runs in that transaction in one round trip, with the results of the
// plain driver, guard failures included, and the transaction stays usable. The one difference: the effect of the
// operation whose assertion failed is undone, where the sequential path keeps it.
func TestUserManagedTransaction(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		base := newKVTable(t, db)
		ctx := ctxT(t)
		db.SetMaxOpenConns(1) // one connection: no failure may cost it
		session := sessionID(t, db)
		abortErr := errors.New("stop")
		isAssertion := func(err error) bool { return errors.Is(err, sqlgen.ErrAssertionFailed) }
		for _, tc := range []struct {
			name     string
			build    func(k *kv, p *genrt.Pipeline) (read func() any)
			check    func(err error) bool
			commit   bool
			want     []row
			wireWant []row // nil: want
		}{
			{"rolled back by the caller", func(k *kv, p *genrt.Pipeline) func() any {
				k.Upd(p, 1, 1)
				g := k.Get(p, 1)
				return func() any { v, err := g.Get(); return fmt.Sprint(v, err) }
			}, func(err error) bool { return err == nil }, false, orig, nil},
			{"committed by the caller", func(k *kv, p *genrt.Pipeline) func() any {
				f := k.Upd(p, 1, 1)
				return func() any { n, err := f.RowsAffected(); return fmt.Sprint(n, err) }
			}, func(err error) bool { return err == nil }, true, []row{{1, 11}, {2, 20}, {3, 130}}, nil},
			{"assertion", func(k *kv, p *genrt.Pipeline) func() any {
				k.Upd(p, 1, 1).AssertRows(1)
				k.Upd(p, 5, 2)
				k.Upd(p, 1, 404).AssertRows(1) // fails
				k.Upd(p, 1000, 3)
				return nil
			}, isAssertion, true, []row{{1, 11}, {2, 25}, {3, 130}}, nil},
			{"abort", func(k *kv, p *genrt.Pipeline) func() any {
				k.Upd(p, 1, 1).AssertRows(1)
				g := k.Get(p, 1)
				ifp(p, g.Found(), func(p *genrt.Pipeline) { p.Abort(abortErr) })
				k.Upd(p, 1000, 3)
				return nil
			}, func(err error) bool { return errors.Is(err, abortErr) }, true, []row{{1, 11}, {2, 20}, {3, 130}}, nil},
			{"assertion on the update that fails after changing a row", func(k *kv, p *genrt.Pipeline) func() any {
				k.Upd(p, 5, 2).AssertRows(2) // changes row 2, then fails
				return nil
			}, isAssertion, true, []row{{1, 10}, {2, 25}, {3, 130}}, []row{{1, 10}, {2, 20}, {3, 130}}},
			{"database error", func(k *kv, p *genrt.Pipeline) func() any {
				k.Upd(p, 1, 1).AssertRows(1)
				k.Ins(p, 1, 0).AssertRows(1) // duplicate key: the transaction stays open, like on the sequential path
				return nil
			}, func(err error) bool { return mysqlNumber(err) == 1062 }, false, orig, nil},
		} {
			var errs, reads [2]string
			for i, pool := range []*sql.DB{db, plain} {
				if _, err := plain.Exec("UPDATE " + base.table + " SET v = id * 10"); err != nil {
					t.Fatal(err)
				}
				k := base.fresh(t)
				tx, err := pool.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				p := genrt.NewPipeline(ctx, pool, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EngineMySQL)
				read := tc.build(k, p)
				err = p.Flush()
				if !tc.check(err) {
					t.Fatalf("%s (pool %d): Flush = %v", tc.name, i, err)
				}
				errs[i] = fmt.Sprint(err)
				if read != nil {
					reads[i] = fmt.Sprint(read())
				}
				// the caller's own work and its commit or rollback go through
				if _, err := tx.ExecContext(ctx, "UPDATE "+k.table+" SET v = v + 100 WHERE id = 3"); err != nil {
					t.Fatalf("%s (pool %d): the transaction is unusable after the pipeline: %v", tc.name, i, err)
				}
				end := tx.Rollback
				if tc.commit {
					end = tx.Commit
				}
				if err := end(); err != nil {
					t.Fatalf("%s (pool %d): commit/rollback: %v", tc.name, i, err)
				}
				want := tc.want
				if pool == db {
					if tc.wireWant != nil {
						want = tc.wireWant
					}
					stats(t, k, 1, 0)
				} else {
					stats(t, k, 0, 1)
				}
				sameRows(t, k.rows(t, plain), want)
			}
			if errs[0] != errs[1] || reads[0] != reads[1] {
				t.Fatalf("%s: mysqlwire pool: %s / %s, plain pool: %s / %s", tc.name, errs[0], reads[0], errs[1], reads[1])
			}
		}

		if got := sessionID(t, db); got != session {
			t.Fatalf("a failed pipeline cost the connection: session %s, now %s", session, got)
		}
		poolIdle(t, db)
	})
}

func TestUnsupportedBatchesFallBackToTheSequentialPath(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		base := newKVTable(t, db)
		ctx := ctxT(t)

		// run the same build on the mysqlwire pool and on the plain pool: the result must be identical
		both := func(name string, run func(k *kv, db *sql.DB) error, wantSeq uint64) {
			kw, kp := base.fresh(t), base.fresh(t)
			errW, errP := run(kw, db), run(kp, plain)
			if (errW == nil) != (errP == nil) || (errW != nil && errW.Error() != errP.Error()) {
				t.Fatalf("%s: wire pool: %v, plain pool: %v", name, errW, errP)
			}
			if st := kw.cache.Stats(); st.WirePipelines != 0 || st.SequentialPipelines != wantSeq {
				t.Fatalf("%s: stats = %+v", name, st)
			}
		}

		type tree struct{ A int }
		both("NaN", func(k *kv, db *sql.DB) error {
			return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
				k.UpdAny(p, math.NaN(), int64(1))
				return nil
			})
		}, 1)
		both("struct", func(k *kv, db *sql.DB) error {
			return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.UpdAny(p, tree{1}, int64(1)); return nil })
		}, 1)
		both("snapshot isolation", func(k *kv, db *sql.DB) error {
			return k.tx(ctx, db, &sql.TxOptions{Isolation: sql.LevelSnapshot}, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
		}, 0) // the transaction cannot even begin on the sequential path
		both("far-away year", func(k *kv, db *sql.DB) error {
			return k.flush(ctx, db, func(p *genrt.Pipeline) { k.SetTS(p, time.Date(12000, 1, 1, 0, 0, 0, 0, time.UTC), 1) })
		}, 1)
		sameRows(t, base.rows(t, plain), orig)

		// a batch larger than the driver's maxAllowedPacket runs sequentially with identical results; one
		// that fits still runs on the wire
		cfg, err := mysql.ParseDSN(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.MaxAllowedPacket = 2048
		c, err := mysqlwire.Connector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		small := sql.OpenDB(c)
		defer small.Close()
		kw := base.fresh(t)
		err = kw.tx(ctx, small, nil, nil, func(p *genrt.Pipeline) error {
			for i := 0; i < 60; i++ {
				kw.Upd(p, 1, int64(1+i%3)).AssertFound()
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		stats(t, kw, 0, 1)
		sameRows(t, base.rows(t, plain), []row{{1, 30}, {2, 40}, {3, 50}})
		if err := kw.tx(ctx, small, nil, nil, func(p *genrt.Pipeline) error {
			kw.Upd(p, 1, 1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		stats(t, kw, 1, 1)
		poolIdle(t, small)
	})
}

// tidbTransactionOptions: TiDB refuses READ ONLY transactions (1235, a no-op function unless
// tidb_enable_noop_functions=1) and the READ UNCOMMITTED / SERIALIZABLE levels (8048, unless
// tidb_skip_isolation_level_check=1); the batch fails with that error and the session stays usable. It has no
// innodb_trx to read the level back from: the integration module observes READ COMMITTED vs REPEATABLE READ
// by behaviour (TestRealEngineMySQLWireTxOptions).
func tidbTransactionOptions(t *testing.T, k *kv, db *sql.DB) {
	t.Helper()
	ctx := ctxT(t)
	for _, c := range []struct {
		opts *sql.TxOptions
		num  uint16
	}{
		{&sql.TxOptions{ReadOnly: true}, 1235},
		{&sql.TxOptions{Isolation: sql.LevelReadUncommitted}, 8048},
		{&sql.TxOptions{Isolation: sql.LevelSerializable}, 8048},
		{&sql.TxOptions{Isolation: sql.LevelReadCommitted}, 0},
		{&sql.TxOptions{Isolation: sql.LevelRepeatableRead}, 0},
	} {
		err := k.tx(ctx, db, c.opts, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
		if mysqlNumber(err) != c.num || (c.num == 0 && err != nil) {
			t.Fatalf("%+v: err = %v, want error %d", c.opts, err, c.num)
		}
	}
	level, err := onSession(t, db, "SELECT @@transaction_isolation")
	if err != nil || len(level) != 1 || level[0] != "REPEATABLE-READ" {
		t.Fatalf("isolation of the session that ran the batches = %q, %v", level, err)
	}
	stats(t, k, 5, 0)
	poolIdle(t, db)
}

func TestTransactionOptionsOverTheWire(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		if e.tidb {
			tidbTransactionOptions(t, k, db)
			return
		}

		err := k.tx(ctx, db, &sql.TxOptions{ReadOnly: true}, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
		if mysqlNumber(err) != 1792 {
			t.Fatalf("a write in a read-only transaction: err = %v", err)
		}
		if err := k.tx(ctx, db, &sql.TxOptions{ReadOnly: true}, nil, func(p *genrt.Pipeline) error { k.Get(p, 1); return nil }); err != nil {
			t.Fatal(err)
		}

		isoVar := "@@transaction_isolation"
		if e.maria {
			isoVar = "@@tx_isolation"
		}
		// the isolation level a transaction actually runs with (read after the transaction did an InnoDB
		// read, which is when it shows up in innodb_trx). innodb_trx is a cache the server refreshes only
		// once nobody has read it for 100 ms, so it may hold an older transaction of the session, or none:
		// the row is the current one when its statement is the one running, which the nonce tells apart.
		// Until then the transaction is run again, after leaving the cache alone for longer than that.
		// (The pause is inherent: there is nothing to wait on, and reading sooner restarts the 100 ms.)
		runs := uint64(0)
		levelInBatch := func(lvl sql.IsolationLevel) string {
			t.Helper()
			for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Duration(105+rand.IntN(50)) * time.Millisecond) {
				seq := nonceSeq.Add(1)
				nonce := fmt.Sprintf("nonce_%d_%d", os.Getpid(), seq)
				q := "SELECT trx_isolation_level, trx_query /* " + nonce + " */ FROM information_schema.innodb_trx WHERE trx_mysql_thread_id = CONNECTION_ID()"
				id := uint32(100 + seq) // a statement of its own for the cache
				iso := &genrt.QueryDescriptor{Name: "Iso", StmtID: id, StmtVerb: genrt.VerbSelect, StaticSQL: q, Segments: []string{q}}
				type trx struct {
					level string
					query sql.NullString
				}
				var got *genrt.RowFuture[trx]
				if err := k.tx(ctx, db, &sql.TxOptions{Isolation: lvl}, nil, func(p *genrt.Pipeline) error {
					k.Get(p, 1)
					got = genrt.QueueRow[trx](p, id, iso, genrt.RenderInput{}, genrt.MakeVariantKey(id, 0, 0, 0), nil, args(), nil,
						func(s genrt.RowScanner, d *trx) error { return s.Scan(&d.level, &d.query) })
					return nil
				}); err != nil {
					t.Fatalf("isolation %v: %v", lvl, err)
				}
				runs++
				v, err := got.Get()
				switch {
				case err == nil && strings.Contains(v.query.String, nonce):
					return v.level
				case err != nil && !errors.Is(err, sql.ErrNoRows):
					t.Fatalf("isolation %v: %v", lvl, err)
				case time.Now().After(deadline):
					t.Fatalf("isolation %v: innodb_trx never showed the running transaction (is another session reading it more than every 100 ms?): %+v, %v", lvl, v, err)
				}
			}
		}
		for lvl, want := range map[sql.IsolationLevel]string{
			sql.LevelReadUncommitted: "READ UNCOMMITTED",
			sql.LevelReadCommitted:   "READ COMMITTED",
			sql.LevelRepeatableRead:  "REPEATABLE READ",
			sql.LevelSerializable:    "SERIALIZABLE",
		} {
			if v := levelInBatch(lvl); v != want {
				t.Fatalf("isolation %v: in the batch the level is %q; want %q", lvl, v, want)
			}
		}
		// SET TRANSACTION applies to the next transaction only: the default of the session that ran the
		// batches is untouched
		level, err := onSession(t, db, "SELECT "+isoVar)
		if err != nil || len(level) != 1 || level[0] != "REPEATABLE-READ" {
			t.Fatalf("isolation of the session that ran the batches = %q, %v", level, err)
		}
		stats(t, k, 2+runs, 0)
		poolIdle(t, db)
	})
}

func TestReturningOnMariaDB(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		ret := &genrt.QueryDescriptor{
			Name: "InsRet", StmtID: 8, StmtVerb: genrt.VerbInsert,
			StaticSQL:      "INSERT INTO " + k.table + " (id, v) VALUES (?, ?) RETURNING id, v",
			Segments:       []string{"INSERT INTO " + k.table + " (id, v) ", "", ", ", "", " RETURNING ", ""},
			Slots:          []genrt.Slot{{Kind: genrt.SlotInsertValuesOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotInsertValuesClose}, {Kind: genrt.SlotSelectCols}},
			SelectColExprs: []string{"id", "v"},
		}
		var got *genrt.RowFuture[row]
		err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
			got = genrt.QueueRow[row](p, 8, ret, genrt.RenderInput{}, genrt.MakeVariantKey(8, 0, 0, 0), nil, args(int64(10), int64(100)), nil,
				func(s genrt.RowScanner, d *row) error { return s.Scan(&d.ID, &d.V) }).AssertRows(1)
			k.Upd(p, 1, 10)
			return nil
		})
		if !e.maria {
			// MySQL has no RETURNING: the batch cannot be expressed, runs sequentially, and the server
			// rejects the statement like it always did.
			if mysqlNumber(err) != 1064 {
				t.Fatalf("err = %v, want a syntax error", err)
			}
			if st := k.cache.Stats(); st.WirePipelines != 0 || st.SequentialPipelines != 1 {
				t.Fatalf("stats = %+v", st)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if v, err := got.Get(); err != nil || v != (row{10, 100}) {
			t.Fatalf("Get = %v, %v", v, err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}, {10, 101}})
		stats(t, k, 1, 0)
		poolIdle(t, db)
	})
}

func TestRawConnectionContract(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)
		upd := func(delta, id int64, assert int64) genrt.PipelineOp {
			return genrt.PipelineOp{Desc: k.upd, Args: []any{delta, id},
				Decorators: genrt.OpDecorators{AssertRows: assert}}
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		err = conn.Raw(func(dc any) error {
			wtp, ok := dc.(wire.TxPipeliner)
			wp, ok2 := dc.(wire.Pipeliner)
			if !ok || !ok2 {
				return errors.New("mysqlwire connections must implement wire.TxPipeliner and wire.Pipeliner")
			}
			// without a transaction of the caller's there is none to run in: declined, nothing is sent
			err := wp.ExecPipeline(ctx, []genrt.PipelineOp{upd(1, 1, -1)})
			if !errors.Is(err, genrt.ErrWireNotApplicable) {
				return fmt.Errorf("ExecPipeline outside a transaction: %v", err)
			}
			// the batch begins and commits a transaction of its own
			ops := []genrt.PipelineOp{upd(1, 1, 1), upd(1, 2, -1)}
			if err := wtp.ExecTxPipeline(ctx, nil, ops); err != nil {
				return err
			}
			if ops[0].RowCount != 1 || ops[1].RowCount != 1 {
				return fmt.Errorf("row counts = %d, %d", ops[0].RowCount, ops[1].RowCount)
			}
			// unsupported isolation and argument: rejected before anything is sent
			if err := wtp.ExecTxPipeline(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}, []genrt.PipelineOp{upd(1, 1, -1)}); !errors.Is(err, genrt.ErrWireNotApplicable) {
				return fmt.Errorf("linearizable: %v", err)
			}
			bad := []genrt.PipelineOp{{Desc: k.upd, Args: []any{make(chan int), int64(1)}, Decorators: genrt.OpDecorators{AssertRows: -1}}}
			if err := wtp.ExecTxPipeline(ctx, nil, bad); !errors.Is(err, genrt.ErrWireNotApplicable) {
				return fmt.Errorf("chan argument: %v", err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 21}, {3, 30}})

		// a server error is attributed to the operation that raised it, the batch is rolled back
		dup := []genrt.PipelineOp{upd(1, 1, -1), {Desc: k.ins, Args: []any{int64(1), int64(0)}, Decorators: genrt.OpDecorators{AssertRows: -1}}}
		err = conn.Raw(func(dc any) error {
			err := dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, dup)
			if mysqlNumber(err) != 1062 || dup[0].Err != nil || mysqlNumber(dup[1].Err) != 1062 {
				return fmt.Errorf("err = %v, op errors = %v / %v", err, dup[0].Err, dup[1].Err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 11}, {2, 21}, {3, 30}})
		// the connection is still perfectly usable
		var n int
		if err := conn.QueryRowContext(ctx, "SELECT 1").Scan(&n); err != nil || n != 1 {
			t.Fatalf("%d, %v", n, err)
		}
	})
}

var dialSeq, nonceSeq atomic.Int64

// Ways cutConn cuts the connection at its next write.
const (
	cutNever   int32 = iota
	cutWriting       // half of the packet reaches the server
	cutWritten       // the whole packet reaches the server, its answer does not reach us
)

type cutConn struct {
	net.Conn
	mode *atomic.Int32
}

func (c cutConn) Write(p []byte) (int, error) {
	switch c.mode.Load() {
	case cutWriting:
		n, _ := c.Conn.Write(p[:len(p)/2])
		_ = c.Conn.Close()
		return n, net.ErrClosed
	case cutWritten:
		n, err := c.Conn.Write(p)
		_ = c.Conn.Close()
		return n, err
	}
	return c.Conn.Write(p)
}

// A transport error in a transaction of our own leaves the outcome unknown (the COMMIT may have been
// processed): the driver reports a *genrt.CommitError (the runtime turns it into ErrCommitOutcomeUnknown, so
// this is tested on the connection). A batch the server did not receive whole changes nothing; one it
// did receive it goes on to run, usually up to and including the COMMIT, but never partly.
func TestTransportErrorInOwnTransactionIsACommitError(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		for _, c := range []struct {
			name string
			mode int32
		}{
			{"while the batch is being written", cutWriting},
			{"after the batch was written", cutWritten},
		} {
			t.Run(c.name, func(t *testing.T) {
				k := newKVTable(t, db)
				cfg, err := mysql.ParseDSN(e.dsn)
				if err != nil {
					t.Fatal(err)
				}
				var mode atomic.Int32
				name := fmt.Sprintf("mysqlwire_test_%d_%d", os.Getpid(), dialSeq.Add(1))
				mysql.RegisterDialContext(name, func(ctx context.Context, addr string) (net.Conn, error) {
					nc, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
					if err != nil {
						return nil, err
					}
					return cutConn{nc, &mode}, nil
				})
				cfg.Net = name
				cn, err := mysqlwire.Connector(cfg)
				if err != nil {
					t.Fatal(err)
				}
				cdb := sql.OpenDB(cn)
				cdb.SetMaxOpenConns(1)
				defer cdb.Close()
				ctx := ctxT(t)
				conn, err := cdb.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				add := func(delta, id int64) genrt.PipelineOp {
					return genrt.PipelineOp{Desc: k.upd, Args: []any{delta, id}, Decorators: genrt.OpDecorators{AssertRows: -1}}
				}
				run := func(ops ...genrt.PipelineOp) error {
					return conn.Raw(func(dc any) error { return dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, ops) })
				}
				// the first pipeline reads the session facts and probes the server before the cut is armed, which
				// therefore hits the batch and nothing else
				if err := run(add(0, 1)); err != nil {
					t.Fatal(err)
				}
				var session string
				if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&session); err != nil {
					t.Fatal(err)
				}
				mode.Store(c.mode)
				err = run(add(1, 1), add(1, 2))
				var ce *genrt.CommitError
				if !errors.As(err, &ce) {
					t.Fatalf("err = %T %v, want *genrt.CommitError", err, err)
				}
				if mysqlNumber(err) != 0 {
					t.Fatalf("a transport error is not a server error: %v", err)
				}
				// only once the server is done with the session is an absent change one that will never appear
				// (a plain read does not see a transaction that is still running)
				waitSessionGone(t, plain, session)
				got := k.rows(t, plain)
				applied := []row{{1, 11}, {2, 21}, {3, 30}}
				if !reflect.DeepEqual(got, orig) && (c.mode == cutWriting || !reflect.DeepEqual(got, applied)) {
					t.Fatalf("rows = %v after the connection was cut %s", got, c.name)
				}
				t.Logf("rows = %v", got)
			})
		}
	})
}

func TestConnectorAndPlainBehaviour(t *testing.T) {
	t.Parallel()
	if _, err := mysqlwire.OpenDB("user:pass@tcp(127.0.0.1:1)/db?parseTime=maybe"); err == nil {
		t.Fatal("OpenDB: expected a DSN error")
	}
	if _, err := mysqlwire.NewConnector("%%not a dsn"); err == nil {
		t.Fatal("NewConnector: expected a DSN error")
	}
	if _, err := mysqlwire.Connector(&mysql.Config{Net: "tcp", Addr: "x", TLSConfig: "no-such-config"}); err == nil {
		t.Fatal("Connector: expected a config error")
	}

	// no location configured: UTC (a bare Config is as good as one from a DSN)
	if _, err := mysqlwire.Connector(&mysql.Config{Net: "tcp", Addr: "127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}

	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ctx := ctxT(t)

		// like the plain driver, which has multiStatements off, the pool refuses a stacked statement (TiDB refuses
		// it with its own error 8130, or 8115 through the prepared protocol, rather than a syntax error)
		for name, pool := range map[string]*sql.DB{"mysqlwire": db, "plain": plain} {
			if _, err := pool.ExecContext(ctx, "DO 0; DO 0"); mysqlNumber(err) != 1064 && (!e.tidb || mysqlNumber(err) != 8130 && mysqlNumber(err) != 8115) {
				t.Fatalf("multi-statement exec on the %s pool: %v", name, err)
			}
		}
		// a statement with a ';' in it that the server does not prepare (MySQL: a stored routine; MariaDB prepares
		// it, TiDB has none) fails with a hint at the way out, and still as the server's error; the plain driver
		// runs it
		if !e.tidb {
			const routine = "CREATE PROCEDURE %s() BEGIN DO 1; DO 2; END"
			proc := k.table + "_p"
			_, err := db.ExecContext(ctx, fmt.Sprintf(routine, proc))
			var ue *mysqlwire.UnpreparableError
			if e.maria && err != nil || !e.maria && (!errors.As(err, &ue) || mysqlNumber(err) != 1295) {
				t.Fatalf("a routine through mysqlwire: %v", err)
			}
			if !e.maria {
				if _, err := plain.ExecContext(ctx, fmt.Sprintf(routine, proc)); err != nil {
					t.Fatalf("a routine through go-sql-driver: %v", err)
				}
			}
			if _, err := plain.ExecContext(ctx, "DROP PROCEDURE "+proc); err != nil {
				t.Fatal(err)
			}
		}
		// ... unless the DSN turns it on: the caller's choice is kept, and the pipelines still run
		cfg, err := mysql.ParseDSN(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.MultiStatements = true
		multi, err := mysqlwire.OpenDB(cfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		defer multi.Close()
		if _, err := multi.ExecContext(ctx, "DO 0; DO 0"); err != nil {
			t.Fatalf("multi-statement exec on a mysqlwire pool with multiStatements=true: %v", err)
		}
		km := k.fresh(t)
		if err := km.tx(ctx, multi, nil, nil, func(p *genrt.Pipeline) error { km.Get(p, 1).AssertFound(); return nil }); err != nil {
			t.Fatal(err)
		}
		stats(t, km, 1, 0)

		// plain statements behave like the plain driver
		if _, err := db.ExecContext(ctx, "UPDATE "+k.table+" SET v = v + ? WHERE id = ?", 5, 1); err != nil {
			t.Fatal(err)
		}
		var v int64
		if err := db.QueryRowContext(ctx, "SELECT v FROM "+k.table+" WHERE id = ?", 1).Scan(&v); err != nil || v != 15 {
			t.Fatalf("v = %d, %v", v, err)
		}
		st, err := db.PrepareContext(ctx, "SELECT v FROM "+k.table+" WHERE id = ?")
		if err != nil {
			t.Fatal(err)
		}
		if err := st.QueryRowContext(ctx, 2).Scan(&v); err != nil || v != 20 {
			t.Fatalf("prepared v = %d, %v", v, err)
		}
		_ = st.Close()
		if _, err := db.ExecContext(ctx, "INSERT INTO "+k.table+" (id, v) VALUES (?, ?)", 1, 1); mysqlNumber(err) != 1062 {
			t.Fatalf("dup insert: %v", err)
		}

		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE "+k.table+" SET v = 0"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		tx, err = db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("UPDATE " + k.table + " SET v = v + 1 WHERE id = 3"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 15}, {2, 20}, {3, 31}})

		// a pipeline can follow a transaction on the same connection, and a pooled connection is reset
		// between uses
		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 3); return nil }); err != nil {
			t.Fatal(err)
		}
		tx, err = db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.Rollback()
		if err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 3); return nil }); err != nil {
			t.Fatal(err)
		}
		stats(t, k, 2, 0)
		sameRows(t, k.rows(t, plain), []row{{1, 15}, {2, 20}, {3, 33}})

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.PingContext(ctx); err != nil {
			t.Fatal(err)
		}
		if err := conn.Raw(func(dc any) error {
			if v, ok := dc.(driver.Validator); ok && !v.IsValid() {
				return errors.New("a live connection is not valid")
			}
			if p, ok := dc.(driver.Pinger); !ok || p.Ping(ctx) != nil {
				return errors.New("ping")
			}
			if r, ok := dc.(driver.SessionResetter); !ok || r.ResetSession(ctx) != nil {
				return errors.New("reset")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
		poolIdle(t, db)
	})
}

func TestConnectorKeepsTheConfig(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		rome, err := time.LoadLocation("Europe/Rome")
		if err != nil {
			t.Skipf("no tz database: %v", err)
		}
		base := newKVTable(t, db)
		ctx := ctxT(t)

		cfg, err := mysql.ParseDSN(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Loc = rome
		cfg.ParseTime = true
		cfg.Collation = "utf8mb4_unicode_ci"
		cfg.ClientFoundRows = true
		c, err := mysqlwire.Connector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.MultiStatements {
			t.Fatal("Connector modified the caller's config")
		}
		cdb := sql.OpenDB(c)
		defer cdb.Close()
		k := base.fresh(t)

		// Loc: the time literal is rendered in the configured location, like a bound argument would be
		want := time.Date(2024, 6, 1, 12, 30, 15, 123456000, time.UTC)
		if err := k.flush(ctx, cdb, func(p *genrt.Pipeline) { k.SetTS(p, want, 1) }); err != nil {
			t.Fatal(err)
		}
		var viaWire, viaPrepared time.Time
		if err := cdb.QueryRowContext(ctx, "SELECT ts FROM "+k.table+" WHERE id = 1").Scan(&viaWire); err != nil {
			t.Fatal(err)
		}
		if !viaWire.Equal(want) {
			t.Fatalf("time written on the wire path reads back as %v, want the instant %v", viaWire, want)
		}
		if _, err := cdb.ExecContext(ctx, "UPDATE "+k.table+" SET ts = ? WHERE id = 2", want); err != nil {
			t.Fatal(err)
		}
		if err := cdb.QueryRowContext(ctx, "SELECT ts FROM "+k.table+" WHERE id = 2").Scan(&viaPrepared); err != nil || !viaPrepared.Equal(viaWire) {
			t.Fatalf("prepared path reads back %v (%v), wire path %v", viaPrepared, err, viaWire)
		}

		// Collation
		var coll string
		if err := cdb.QueryRowContext(ctx, "SELECT @@collation_connection").Scan(&coll); err != nil || coll != "utf8mb4_unicode_ci" {
			t.Fatalf("collation = %q, %v", coll, err)
		}

		// ClientFoundRows: ROW_COUNT() counts found rows, so a no-op update still has an affected row and
		// satisfies the assertion, exactly like the sequential path
		for _, db := range []*sql.DB{cdb} {
			var f *genrt.ExecFuture
			err := k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
				f = k.Upd(p, 0, 1).AssertRows(1)
				return nil
			})
			if err != nil {
				t.Fatalf("ClientFoundRows: %v", err)
			}
			if n, _ := f.RowsAffected(); n != 1 {
				t.Fatalf("ClientFoundRows: rows affected = %d", n)
			}
		}
		stats(t, k, 2, 0)
	})
}

// The recorded leaves of a compound condition keep their values across INSERTs queued between them and the If: the
// generated key of the INSERT at operation n and the leaf whose condition ID is n are different session variables.
func TestCompoundConditionLeavesAcrossInserts(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		t.Parallel()
		k := newKVTable(t, plain)
		run := func(db *sql.DB) string {
			if _, err := plain.Exec("DELETE FROM " + k.table + " WHERE id >= 4"); err != nil {
				t.Fatal(err)
			}
			if _, err := plain.Exec("UPDATE " + k.table + " SET v = id*10"); err != nil {
				t.Fatal(err)
			}
			var chain *genrt.IfChain[*genrt.Pipeline]
			err := k.tx(ctxT(t), db, nil, nil, func(p *genrt.Pipeline) error {
				a := k.Upd(p, 1, 1) // found; its leaf is recorded for the If
				for j := range int64(4) {
					k.Ins(p, 4+j, 7) // operations 1..4 record their generated keys
				}
				c := k.Upd(p, 1, 9) // not found
				chain = ifp(p, a.Found().And(c.NotFound()), func(p *genrt.Pipeline) { k.Upd(p, 1000, 3) })
				return nil
			})
			return fmt.Sprintf("err=%v taken=%v rows=%v", err, chain.Taken(0), k.rows(t, plain))
		}
		if w, s := run(db), run(plain); w != s {
			t.Errorf("single round trip %s\nsequential %s", w, s)
		}
	})
}

// ifp is the generated Pipeline.If for tests that queue on a *genrt.Pipeline directly.
func ifp(p *genrt.Pipeline, cond genrt.PipelineCond, fn func(*genrt.Pipeline)) *genrt.IfChain[*genrt.Pipeline] {
	return genrt.If(p, cond, fn, func(h *genrt.Pipeline) *genrt.Pipeline { return h })
}
