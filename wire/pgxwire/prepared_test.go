package pgxwire_test

// Hot statements prepared in-band on real servers (named.go): one turn per call whatever the statement's state,
// what the server holds is what the driver believes and never more than the bound, and a server that lost or
// invalidated a prepared statement costs at most one resend of a batch that provably did not commit.

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// wireCounter counts what a pool's connections write: the batches, and their bytes. A simple Query (the ping of
// database/sql's session reset) does not count.
type wireCounter struct{ writes, bytes atomic.Int64 }

type countedConn struct {
	net.Conn
	n *wireCounter
}

func (c countedConn) Write(p []byte) (int, error) {
	if len(p) > 0 && p[0] != 'Q' {
		c.n.writes.Add(1)
		c.n.bytes.Add(int64(len(p)))
	}
	return c.Conn.Write(p)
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
	n := &wireCounter{}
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

func hotKV(t *testing.T, db *sql.DB, limit int) *kv {
	t.Helper()
	k := newKVTable(t, db)
	_ = k.cache.Close()
	k.cache = genrt.NewStmtCache(genrt.WithMaxPreparedStmts(limit))
	t.Cleanup(func() { _ = k.cache.Close() })
	return k
}

// The first use sends the statement unprepared, the second prepares it and the third only binds it: one turn
// each, and fewer bytes once prepared. CacheStats.InbandPrepares counts the one prepare.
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
			if want := min(i, 1); len(held) != want {
				t.Fatalf("call %d: the server holds %v", i+1, held)
			}
		}
		t.Logf("bytes per call: %v", sizes)
		if !slices.Equal(turns, []int64{1, 1, 1, 1}) || sizes[2] >= sizes[0] || sizes[3] != sizes[2] {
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
		case e.crdb || e.yb: // they may plan the statement again by themselves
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
