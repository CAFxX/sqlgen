package pgxwire_test

// Hot statements prepared in-band on real servers (named.go): one turn per call whatever the statement's state,
// what the server holds is what the driver believes and never more than the bound, and a server that lost or
// invalidated a prepared statement costs at most one resend of a batch that provably did not commit.

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// wireCounter counts what a pool's connections write: the batches, and their bytes. A simple Query (the ping of
// database/sql's session reset) does not count, but in all, which counts every write. While recording, it also keeps
// the messages written (sentMessages). Armed (stallNextWrite), it holds a write as a stalled CPU would.
type wireCounter struct {
	writes, bytes, all atomic.Int64
	recording          atomic.Bool
	mu                 sync.Mutex
	sent               []string
	stall              atomic.Int32  // the stall* phase of the write held
	readerBlocked      chan struct{} // the held write may return; capacity 1
}

// The phases of a held write (wireCounter.stallNextWrite).
const (
	stallOff      int32 = iota // no write held, or it returned
	stallArmed                 // the next write is held
	stallWritten               // held: waiting for a read to return the server's answer
	stallAnswered              // held: waiting for the next read to begin
)

// stallNextWrite holds the next write, once sent, until pgx's background reader (started by a write that has not
// returned within 15 ms) has read the server's answer and is reading the socket again: pgx then stops it while it is
// blocked there, as when the CPU stalls a write under load. The pool must have one connection.
func (n *wireCounter) stallNextWrite() { n.stall.Store(stallArmed) }

// stalled says whether the write stallNextWrite held went through every phase.
func (n *wireCounter) stalled() bool { return n.stall.Load() == stallOff }

// settle hands the pool's one connection out and back, unused, until a hand-out writes nothing. A write pgx found
// slow leaves its background reader blocked on the socket, and the next hand-out's check pings to end it (pgconn's
// SyncConn, liveness.go): that turn belongs to whatever wrote last, so a measurement settles first.
func (n *wireCounter) settle(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	for range 4 { // a ping of its own may be slow: a second hand-out ends what it started
		before := n.all.Load()
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if n.all.Load() == before {
			return
		}
	}
	t.Fatal("every hand-out of the connection writes")
}

type countedConn struct {
	net.Conn
	n *wireCounter
}

// NetConn returns the connection c counts: pgxwire looks at its socket (liveness.go), so a reused connection is
// pinged only after DefaultPingAfterIdle, not pgx's one second, which a loaded machine can exceed between two calls.
func (c countedConn) NetConn() net.Conn { return c.Conn }

func (c countedConn) Read(p []byte) (int, error) {
	if c.n.stall.CompareAndSwap(stallAnswered, stallOff) {
		c.n.readerBlocked <- struct{}{}
	}
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.n.stall.CompareAndSwap(stallWritten, stallAnswered)
	}
	return n, err
}

func (c countedConn) Write(p []byte) (int, error) {
	c.n.all.Add(1)
	if c.n.recording.Load() {
		c.n.mu.Lock()
		c.n.sent = append(c.n.sent, sentMessages(p)...)
		c.n.mu.Unlock()
	}
	if len(p) > 0 && p[0] != 'Q' {
		c.n.writes.Add(1)
		c.n.bytes.Add(int64(len(p)))
	}
	if !c.n.stall.CompareAndSwap(stallArmed, stallWritten) {
		return c.Conn.Write(p)
	}
	n, err := c.Conn.Write(p)
	if err == nil {
		select { // bounded: should pgx's reader never come, the write is merely late (stalled says so)
		case <-c.n.readerBlocked:
		case <-time.After(10 * time.Second):
		}
	}
	return n, err
}

// record runs call and returns the messages written meanwhile (sentMessages).
func (n *wireCounter) record(call func()) []string {
	n.mu.Lock()
	n.sent = nil
	n.mu.Unlock()
	n.recording.Store(true)
	call()
	n.recording.Store(false)
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sent
}

// sentMessages names the frontend messages of a write: their type, and for a Query or a Parse the first word of the
// statement, upper-cased ("Q BEGIN", "P SELECT", "B", "E", "S").
func sentMessages(p []byte) (names []string) {
	for len(p) >= 5 {
		size := int(binary.BigEndian.Uint32(p[1:5]))
		if size < 4 || 1+size > len(p) {
			return append(names, "partial "+string(p[0]))
		}
		kind, body := p[0], p[5:1+size]
		p = p[1+size:]
		var text []byte
		switch kind {
		case 'Q':
			text = body
		case 'P':
			if _, after, ok := bytes.Cut(body, []byte{0}); ok { // past the statement's name
				text = after
			}
		}
		name := string(kind)
		statement, _, _ := bytes.Cut(text, []byte{0})
		if words := strings.Fields(string(statement)); len(words) > 0 {
			name += " " + strings.ToUpper(words[0])
		}
		names = append(names, name)
	}
	return names
}

// measure runs call and returns how many writes (turns) and bytes it took.
func (n *wireCounter) measure(call func() error) (turns, bytes int64, err error) {
	w, b := n.writes.Load(), n.bytes.Load()
	err = call()
	return n.writes.Load() - w, n.bytes.Load() - b, err
}

// onePool opens a pool of one connection to e through pgxwire, counting what it writes.
func onePool(t *testing.T, e testEngine, mode pgx.QueryExecMode) (*sql.DB, *wireCounter) {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsnFor(e))
	if err != nil {
		t.Fatal(err)
	}
	if mode != 0 {
		cfg.DefaultQueryExecMode = mode
	}
	n := &wireCounter{readerBlocked: make(chan struct{}, 1)}
	dial := cfg.DialFunc
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return countedConn{c, n}, nil
	}
	db := sql.OpenDB(pgxwire.Connector(cfg))
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(context.Background()); err != nil { // the connection's startup is no call's
		t.Fatal(err)
	}
	return db, n
}

// preparedOn returns what the pool's one connection holds prepared, as the driver believes it and as the server's
// pg_prepared_statements of that session says (read through the simple protocol, which prepares nothing).
func preparedOn(t *testing.T, ctx context.Context, db *sql.DB) (driver, server map[string]string) {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.Raw(func(dc any) error { driver = pgxwire.HeldPrepared(dc); return nil })
	const list = `SELECT name, statement FROM pg_prepared_statements WHERE name LIKE 'sqlgen\_%'`
	rows, err := conn.QueryContext(ctx, list, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	server = map[string]string{}
	for rows.Next() {
		var name, text string
		if err := rows.Scan(&name, &text); err != nil {
			t.Fatal(err)
		}
		server[name] = pgxwire.ServerText(text)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return driver, server
}

// checkPrepared fails unless the server holds exactly what the driver believes, every name stands for its text,
// and there are at most limit.
func checkPrepared(t *testing.T, ctx context.Context, db *sql.DB, limit int) map[string]string {
	t.Helper()
	driver, server := preparedOn(t, ctx, db)
	if !maps.Equal(driver, server) || len(server) > limit {
		t.Fatalf("the server holds %v, the driver believes %v (bound %d)", server, driver, limit)
	}
	for name, text := range server {
		if pgxwire.StmtName(text) != name {
			t.Fatalf("%s holds %q", name, text)
		}
	}
	return server
}

// execSimple runs sql on the pool's one connection, or in tx, through the simple protocol.
func execSimple(t *testing.T, ctx context.Context, x interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, sql string) {
	t.Helper()
	if _, err := x.ExecContext(ctx, sql, pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// heldOn is how many statements a connection to e holds once n are hot: none on CockroachDB, which prepares nothing
// (named.go, TestHotStatementReadsTheTypeAColumnChangedTo).
func heldOn(e testEngine, n int) int {
	if e.crdb {
		return 0
	}
	return n
}

func hotKV(t *testing.T, db *sql.DB, limit int) *kv {
	t.Helper()
	k := newKVTable(t, db)
	_ = k.cache.Close()
	k.cache = genrt.NewStmtCache(genrt.WithMaxPreparedStmts(limit))
	t.Cleanup(func() { _ = k.cache.Close() })
	return k
}

// The first use sends the statement unprepared, the second prepares it and the third only binds it: one turn
// each, and fewer bytes once prepared (on CockroachDB every use sends it unprepared). CacheStats.InbandPrepares
// counts the one prepare.
func TestHotStatementsArePreparedInBand(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		var turns, sizes []int64
		for i := range 4 {
			turn, size, err := n.measure(func() error {
				return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
			})
			if err != nil {
				t.Fatal(err)
			}
			turns, sizes = append(turns, turn), append(sizes, size)
			held := checkPrepared(t, ctx, db, 256)
			if want := heldOn(e, min(i, 1)); len(held) != want {
				t.Fatalf("call %d: the server holds %v", i+1, held)
			}
		}
		t.Logf("bytes per call: %v", sizes)
		prepared := heldOn(e, 1) == 1
		smaller := sizes[2] < sizes[0]
		if !slices.Equal(turns, []int64{1, 1, 1, 1}) || smaller != prepared || sizes[3] != sizes[2] {
			t.Fatalf("turns %v, bytes %v", turns, sizes)
		}
	})
}

// Under a bound of one, two statements taking turns are each prepared in turn: the other is closed in the same
// write, and every call takes one turn. Every call but the first two (cold) prepares, and InbandPrepares counts it.
func TestHotStatementsUnderABoundOfOne(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 1)
		for i := range 8 {
			turn, _, err := n.measure(func() error {
				return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
					if i%2 == 0 {
						k.Upd(p, 1, 1)
					} else {
						k.Get(p, 1)
					}
					return nil
				})
			})
			if err != nil || turn != 1 {
				t.Fatalf("call %d: %d turns, %v", i+1, turn, err)
			}
			checkPrepared(t, ctx, db, 1)
		}
	})
}

// Operations whose text is rendered for the batch (a condition read back, an If around another) are prepared from
// their second use, with no plain use of the statements they start from; the values change, the texts do not. Once
// the server dropped them (DEALLOCATE ALL), the batch is sent once more in two turns: the statement that failed under
// a new text, sent unprepared that time (it is the same use), and prepared by the next call.
func TestRenderedOperationsArePrepared(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		if heldOn(e, 1) == 0 {
			t.Skip("nothing is prepared here")
		}
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		call := func(v int64) (turns, bytes int64, err error) {
			return n.measure(func() error {
				return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error {
					hit := k.Get(p, 1)
					ifp(p, hit.Found(), func(p *genrt.Pipeline) { k.Upd(p, 1, v) })
					return nil
				})
			})
		}
		var held map[string]string
		var sizes []int64
		for i := range 3 {
			turns, size, err := call(int64(10 + i))
			if err != nil || turns != 1 {
				t.Fatalf("call %d: %d turns, %v", i+1, turns, err)
			}
			held = checkPrepared(t, ctx, db, 256)
			if want := min(i, 1) * 2; len(held) != want {
				t.Fatalf("call %d: the server holds %v", i+1, held)
			}
			sizes = append(sizes, size)
		}
		gated := 0
		for _, text := range held {
			if strings.Contains(text, "current_setting") {
				gated++
			}
		}
		if gated != 1 || sizes[2] >= sizes[0] {
			t.Fatalf("the server holds %v; bytes per call %v", held, sizes)
		}
		execSimple(t, ctx, db, "DEALLOCATE ALL")
		if turns, _, err := call(20); err != nil || turns != 2 {
			t.Fatalf("after DEALLOCATE ALL: %d turns, %v", turns, err)
		}
		again := checkPrepared(t, ctx, db, 256)
		for name := range again {
			if _, ok := held[name]; len(again) != 1 || !ok {
				t.Fatalf("after DEALLOCATE ALL the server holds %v, before %v", again, held)
			}
		}
		if turns, _, err := call(21); err != nil || turns != 1 {
			t.Fatalf("the next call: %d turns, %v", turns, err)
		}
		if again = checkPrepared(t, ctx, db, 256); len(again) != 2 || maps.Equal(again, held) {
			t.Fatalf("the server holds %v, before DEALLOCATE ALL %v", again, held)
		}
	})
}

// A statement the server dropped behind the driver's back (DEALLOCATE ALL): in a transaction of the batch's own
// the batch, rolled back, is sent once more and writes its row exactly once; in the caller's the error is the
// caller's, and the next call succeeds in one turn.
func TestDeallocateAllBehindTheDriversBack(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		if heldOn(e, 1) == 0 {
			t.Skip("nothing is prepared here")
		}
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		insert := func(id int64) error {
			return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Ins(p, id, id); return nil })
		}
		for id := int64(10); id < 12; id++ {
			if err := insert(id); err != nil {
				t.Fatal(err)
			}
		}
		if held := checkPrepared(t, ctx, db, 256); len(held) != 1 {
			t.Fatalf("the insert is not prepared: %v", held)
		}
		execSimple(t, ctx, db, "DEALLOCATE ALL")
		turns, _, err := n.measure(func() error { return insert(12) })
		if err != nil || turns != 2 {
			t.Fatalf("%d turns, %v", turns, err)
		}
		checkPrepared(t, ctx, db, 256)

		for id := int64(13); id < 15; id++ { // hot again under its new text
			if err := insert(id); err != nil {
				t.Fatal(err)
			}
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		execSimple(t, ctx, tx, "DEALLOCATE ALL")
		p := genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EnginePostgres)
		k.Ins(p, 15, 15)
		if err := p.Flush(); pgCode(err) != "26000" {
			t.Fatalf("in the caller's transaction: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		turns, _, err = n.measure(func() error { return insert(16) })
		if err != nil || turns != 1 {
			t.Fatalf("the next call: %d turns, %v", turns, err)
		}
		checkPrepared(t, ctx, db, 256)
		want := []row{{1, 10}, {2, 20}, {3, 30}, {10, 10}, {11, 11}, {12, 12}, {13, 13}, {14, 14}, {16, 16}}
		sameRows(t, k.rows(t, plain), want)
	})
}

// A prepared statement whose result type a schema change altered (0A000 on PostgreSQL): the write ahead of it in
// the same transaction of the batch's own was rolled back with it, so the batch is sent once more and writes once;
// in the caller's transaction the error is the caller's, and the next call succeeds.
func TestResultTypeChangeOfAPreparedStatement(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		get := func(build func(p *genrt.Pipeline)) error {
			return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { build(p); k.Get(p, 1); return nil })
		}
		alter := func(typ string) {
			t.Helper()
			alter := "ALTER TABLE " + k.table + " ALTER COLUMN v TYPE " + typ + " USING v::" + typ
			if _, err := shared.ExecContext(ctx, alter); err != nil {
				t.Skipf("%s cannot change a column's type here: %v", e.name, err)
			}
		}
		for range 2 {
			if err := get(func(*genrt.Pipeline) {}); err != nil {
				t.Fatal(err)
			}
		}
		alter("numeric")
		if err := get(func(p *genrt.Pipeline) { k.Ins(p, 20, 20) }); err != nil {
			t.Fatal(err)
		}
		checkPrepared(t, ctx, db, 256)
		for range 2 {
			if err := get(func(*genrt.Pipeline) {}); err != nil {
				t.Fatal(err)
			}
		}
		alter("bigint")
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		p := genrt.NewPipeline(ctx, db, k.cache, genrt.NewTxStmtCache(tx), true, genrt.EnginePostgres)
		k.Ins(p, 21, 21)
		k.Get(p, 1)
		ferr := p.Flush()
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		switch code := pgCode(ferr); {
		case code == "0A000":
		case e.crdb && ferr == nil: // nothing is prepared there
		case e.yb: // it may plan the statement again by itself
			t.Logf("in the caller's transaction: %v", ferr)
		default:
			t.Fatalf("in the caller's transaction: %v", ferr)
		}
		if err := get(func(p *genrt.Pipeline) { k.Ins(p, 22, 22) }); err != nil {
			t.Fatal(err)
		}
		checkPrepared(t, ctx, db, 256)
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}, {20, 20}, {22, 22}})
	})
}

// idValuer is an argument pgxwire leaves to pgx (a driver.Valuer of the application's own).
type idValuer int64

func (v idValuer) Value() (driver.Value, error) { return int64(v), nil }

// A hot statement reads columns that a schema change gave other types (dropped and added again) as values of the
// new types, exactly, on the pipeline and the sequential path, and on pgx's when an argument takes the call there:
// never decoded as the old type, which would fail (a BIGINT beyond INT4) or, worse, silently round (a DOUBLE
// PRECISION read as a REAL). PostgreSQL holds the statement prepared and answers its next use with 0A000;
// CockroachDB keeps announcing the old types for a prepared statement while it returns the new values, so nothing
// of sqlgen's is prepared there, by pgxwire or by pgx's statement cache. One table and one round of DDL serve
// every path (YugabyteDB's DDL takes seconds, and its subtests take turns: no parallel subtests here).
func TestHotStatementReadsTheTypeAColumnChangedTo(t *testing.T) {
	t.Parallel()
	changes := []struct {
		from, old string
		oldValue  any
		to, new   string
		newValue  any
	}{
		{"INT4", "1", int64(1), "BIGINT", "3000000000", int64(3_000_000_000)},
		{"REAL", "0.5", 0.5, "DOUBLE PRECISION", "0.1", 0.1},
		{"NUMERIC(10,2)", "1.25", "1.25", "NUMERIC(12,4)", "1.2345", "1.2345"},
		{"INT4", "1", int64(1), "TEXT", "'x'", "x"},
	}
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		cols, olds := make([]string, len(changes)), make([]string, len(changes))
		var defs strings.Builder
		for i, c := range changes {
			cols[i], olds[i] = fmt.Sprintf("v%d", i), c.old
			fmt.Fprintf(&defs, ", %s %s NOT NULL", cols[i], c.from)
		}
		table := newTable(t, shared, "CREATE TABLE %s (id BIGINT PRIMARY KEY"+defs.String()+")")
		execSimple(t, ctx, shared, "INSERT INTO "+table+" VALUES (1, "+strings.Join(olds, ", ")+")")
		get := &genrt.QueryDescriptor{
			Name: "GetV", StmtID: 1, StmtVerb: genrt.VerbSelect,
			StaticSQL:      "SELECT " + strings.Join(cols, ", ") + " FROM " + table + " WHERE id = $1",
			Segments:       []string{"SELECT ", " FROM " + table + " WHERE id = ", ""},
			Slots:          []genrt.Slot{{Kind: genrt.SlotSelectCols}, {Kind: genrt.SlotScalar}},
			SelectColExprs: cols,
		}
		key := genrt.MakeVariantKey(1, 0, 0, 0)
		type reader struct {
			path  string
			db    *sql.DB
			cache *genrt.StmtCache
		}
		// read reads the row on r's path, and fails unless its values are want's.
		read := func(r reader, want func(i int) any) error {
			got := make([]any, len(changes))
			dest := make([]any, len(got))
			for i := range got {
				dest[i] = &got[i]
			}
			var err error
			if r.path == "pipeline" {
				build := func(p *genrt.Pipeline) error {
					genrt.QueueRow[any](p, 1, get, genrt.RenderInput{}, key, nil, args(int64(1)), nil,
						func(s genrt.RowScanner, _ *any) error { return s.Scan(dest...) })
					return nil
				}
				err = genrt.RunPipelineTx(ctx, r.db, r.cache, nil, true, genrt.EnginePostgres, nil, nil, build)
			} else {
				var id any = int64(1)
				if r.path == "pgx" {
					id = idValuer(1)
				}
				in := genrt.RenderInput{}
				row, call, qerr := r.cache.QueryRow(ctx, r.db, nil, true, key, 1, genrt.ComputeBatchShapeTag(0, 0), 0,
					nil, genrt.DialectDollar, get, &in, id)
				if err = qerr; err == nil {
					err = call.EndRow(ctx, nil, genrt.EnginePostgres, row, row.Scan(dest...))
				}
			}
			if err != nil {
				return err
			}
			for i, v := range got {
				if v != want(i) {
					return fmt.Errorf("%s to %s: read %#v, want %#v", changes[i].from, changes[i].to, v, want(i))
				}
			}
			return nil
		}
		var readers []reader
		for _, path := range []string{"pipeline", "sequential", "pgx"} {
			db, _ := onePool(t, e, 0)
			cache := genrt.NewStmtCache(genrt.WithMaxPreparedStmts(256))
			t.Cleanup(func() { _ = cache.Close() })
			r := reader{path, db, cache}
			readers = append(readers, r)
			for i := range 3 { // cold, prepared, then bound by name
				if err := read(r, func(i int) any { return changes[i].oldValue }); err != nil {
					t.Fatalf("%s path, call %d: %v", path, i+1, err)
				}
			}
			want := heldOn(e, 1)
			if path == "pgx" {
				want = 0
			}
			if held := checkPrepared(t, ctx, db, 256); len(held) != want {
				t.Fatalf("%s path: the server holds %v", path, held)
			}
		}
		drops, adds := make([]string, len(changes)), make([]string, len(changes))
		for i, c := range changes {
			drops[i] = "DROP COLUMN " + cols[i]
			adds[i] = "ADD COLUMN " + cols[i] + " " + c.to + " NOT NULL DEFAULT " + c.new
		}
		execSimple(t, ctx, shared, "ALTER TABLE "+table+" "+strings.Join(drops, ", "))
		execSimple(t, ctx, shared, "ALTER TABLE "+table+" "+strings.Join(adds, ", "))
		for _, r := range readers {
			for i := range 2 {
				err := read(r, func(i int) any { return changes[i].newValue })
				if err != nil && i == 0 && e.yb { // it may give no proof that the read did not run
					t.Logf("%s path, call after the change: %v", r.path, err)
					continue
				}
				if err != nil {
					t.Fatalf("%s path, call %d after the change: %v", r.path, i+1, err)
				}
			}
			checkPrepared(t, ctx, r.db, 256)
		}
	})
}

// With a configuration for a statement-unaware pooler (QueryExecModeExec), nothing is prepared.
func TestPoolerModePreparesNothing(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, pgx.QueryExecModeExec)
		k := hotKV(t, shared, 256)
		var sizes []int64
		for range 3 {
			_, size, err := n.measure(func() error {
				return k.tx(ctx, db, nil, nil, func(p *genrt.Pipeline) error { k.Upd(p, 1, 1); return nil })
			})
			if err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, size)
		}
		driver, server := preparedOn(t, ctx, db)
		if driver != nil || len(server) != 0 || sizes[0] != sizes[2] {
			t.Fatalf("the driver holds %v, the server %v; bytes %v", driver, server, sizes)
		}
	})
}

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}
