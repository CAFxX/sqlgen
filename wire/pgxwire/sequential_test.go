package pgxwire_test

// The statements sqlgen runs one at a time (sequential.go) on real servers: one turn per call whatever the
// statement's state, inside a transaction or not; what the server holds is what the driver believes; a
// prepared statement the server lost or invalidated costs at most one resend of a call that provably did not
// run; and results read in the text format are exact whatever the session's settings, or the call runs as pgx
// runs it.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// seqGet reads row id as generated code does on the sequential path: through the statement cache, on db or in
// the transaction of tc.
func (k *kv) seqGet(ctx context.Context, db *sql.DB, tc *genrt.TxStmtCache, id int64) (row, error) {
	in := genrt.RenderInput{}
	r, call, err := k.cache.QueryRow(ctx, db, tc, true, genrt.MakeVariantKey(2, 0, 0, 0), 2,
		genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, k.get, &in, id)
	if err != nil {
		return row{}, err
	}
	var out row
	return out, call.EndRow(ctx, tc, genrt.EnginePostgres, r, r.Scan(&out.ID, &out.V))
}

// seqUpd adds delta to row id on the sequential path.
func (k *kv) seqUpd(ctx context.Context, db *sql.DB, tc *genrt.TxStmtCache, delta, id int64) error {
	in := genrt.RenderInput{}
	_, err := k.cache.Exec(ctx, db, tc, true, genrt.MakeVariantKey(1, 0, 0, 0), 1, genrt.ComputeBatchShapeTag(0, 0),
		0, nil, genrt.DialectDollar, k.upd, &in, delta, id)
	return err
}

// stmtDesc registers a statement of the text head, or head $1 tail with one argument.
func stmtDesc(name, head, tail string, args int) *genrt.QueryDescriptor {
	d := &genrt.QueryDescriptor{Name: name, StmtVerb: genrt.VerbSelect, Segments: []string{head}}
	if args > 0 {
		d.Segments = append(d.Segments, tail)
		d.Slots = []genrt.Slot{{Kind: genrt.SlotScalar}}
	}
	return genrt.RegisterDescriptor(genrt.EnginePostgres, d)
}

// seqRows runs desc on the sequential path, through cache, and returns its rows read into the Go values
// database/sql hands out (scan targets any).
func seqRows(ctx context.Context, db *sql.DB, tc *genrt.TxStmtCache, cache *genrt.StmtCache,
	desc *genrt.QueryDescriptor, args ...any,
) ([][]any, error) {
	in := genrt.RenderInput{}
	rows, call, err := cache.Query(ctx, db, tc, true, genrt.MakeVariantKey(desc.StmtID, 0, 0, 0), desc.StmtID,
		genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, desc, &in, args...)
	if err != nil {
		return nil, err
	}
	defer genrt.ReleaseRows(nil, 0, &rows, &call, nil)
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]any
	for rows.Next() {
		vals, ptrs := make([]any, len(cols)), make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return out, err
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

// The sequences of the round-trip audit (F3): a statement's first call, its promotion, the steady state, a call
// inside a transaction, two statements taking turns under a bound of one, and closing the cache cost one turn per
// call (a transaction's BEGIN rides with its call; its COMMIT, pgx's simple query, is not counted) and nothing to
// close.
func TestSequentialCallsAreOneTurn(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		measure := func(what string, calls int, call func() error) []int64 {
			t.Helper()
			var turns, sizes []int64
			for range calls {
				turn, size, err := n.measure(call)
				if err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				turns, sizes = append(turns, turn), append(sizes, size)
			}
			t.Logf("%s: turns %v, bytes %v", what, turns, sizes)
			return sizes
		}
		get := func() error { _, err := k.seqGet(ctx, db, nil, 1); return err }
		sizes := measure("calls", 4, get)
		prepared := heldOn(e, 1) == 1 // else every call is sent alike after the first, which checks the settings
		if prepared && sizes[2] >= sizes[0] || !prepared && sizes[2] != sizes[1] || sizes[3] != sizes[2] {
			t.Errorf("a prepared call is not smaller, or an unprepared one is: bytes %v", sizes)
		}
		if held := checkPrepared(t, ctx, db, 256); len(held) != heldOn(e, 1) {
			t.Fatalf("the server holds %v", held)
		}
		measure("InTx", 3, func() error {
			return genrt.RunTxWithRetry(ctx, db, nil, nil, nil, nil, func(tc *genrt.TxStmtCache) error {
				_, err := k.seqGet(ctx, db, tc, 2)
				return err
			})
		})
		measure("writes", 3, func() error { return k.seqUpd(ctx, db, nil, 1, 3) })
		turns, _, err := n.measure(func() error { return k.cache.Close() })
		if err != nil || turns != 0 {
			t.Fatalf("closing the cache: %d turns, %v", turns, err)
		}
		// the names die with the connection, or are closed when a cache in use evicts them
		if held := checkPrepared(t, ctx, db, 256); len(held) != heldOn(e, 2) {
			t.Fatalf("the server holds %v", held)
		}
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 33}})

		k1 := hotKV(t, shared, 1)
		for i := range 8 {
			turn, _, err := n.measure(func() error {
				if i%2 == 0 {
					return k1.seqUpd(ctx, db, nil, 1, 1)
				}
				_, err := k1.seqGet(ctx, db, nil, 1)
				return err
			})
			if err != nil || turn != 1 {
				t.Fatalf("under a bound of one, call %d: %d turns, %v", i+1, turn, err)
			}
			checkPrepared(t, ctx, db, 3) // the bound is the cache's: k's two may still be held
		}
	})
}

// A statement the server dropped behind the driver's back (DEALLOCATE ALL): outside a transaction the call is
// made again, once, with proof that it did not run, and writes once; in the caller's transaction the error is
// the caller's, and the next call succeeds in one turn.
func TestSequentialDeallocateAll(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		if heldOn(e, 1) == 0 {
			t.Skip("nothing is prepared here")
		}
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		for range 2 {
			if err := k.seqUpd(ctx, db, nil, 1, 1); err != nil {
				t.Fatal(err)
			}
		}
		execSimple(t, ctx, db, "DEALLOCATE ALL")
		turns, _, err := n.measure(func() error { return k.seqUpd(ctx, db, nil, 1, 1) })
		if err != nil || turns != 2 {
			t.Fatalf("%d turns, %v", turns, err)
		}
		checkPrepared(t, ctx, db, 256)
		for range 2 { // hot again under its new text
			if err := k.seqUpd(ctx, db, nil, 1, 1); err != nil {
				t.Fatal(err)
			}
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		execSimple(t, ctx, tx, "DEALLOCATE ALL")
		if err := k.seqUpd(ctx, db, genrt.NewTxStmtCache(tx), 100, 1); pgCode(err) != "26000" {
			t.Fatalf("in the caller's transaction: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		turns, _, err = n.measure(func() error { return k.seqUpd(ctx, db, nil, 1, 1) })
		if err != nil || turns != 1 {
			t.Fatalf("the next call: %d turns, %v", turns, err)
		}
		checkPrepared(t, ctx, db, 256)
		sameRows(t, k.rows(t, plain), []row{{1, 16}, {2, 20}, {3, 30}})
	})
}

// A prepared statement whose result type a schema change altered (0A000 on PostgreSQL): outside a transaction the
// call is made again with a new text; in the caller's transaction the error is the caller's, and the next call
// succeeds.
func TestSequentialResultTypeChange(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		k := hotKV(t, shared, 256)
		alter := func(typ string) {
			t.Helper()
			alter := "ALTER TABLE " + k.table + " ALTER COLUMN v TYPE " + typ + " USING v::" + typ
			if _, err := shared.ExecContext(ctx, alter); err != nil {
				t.Skipf("%s cannot change a column's type here: %v", e.name, err)
			}
		}
		get := func(tc *genrt.TxStmtCache) error {
			r, err := k.seqGet(ctx, db, tc, 1)
			if err == nil && r != (row{1, 10}) {
				err = fmt.Errorf("read %v", r)
			}
			return err
		}
		for range 2 {
			if err := get(nil); err != nil {
				t.Fatal(err)
			}
		}
		alter("numeric")
		if err := get(nil); err != nil && !e.yb {
			t.Fatal(err) // (they may give no proof that it did not run)
		}
		if err := get(nil); err != nil {
			t.Fatal(err)
		}
		checkPrepared(t, ctx, db, 256)
		for range 2 {
			if err := get(nil); err != nil {
				t.Fatal(err)
			}
		}
		alter("bigint")
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		gerr := get(genrt.NewTxStmtCache(tx))
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		switch code := pgCode(gerr); {
		case code == "0A000":
		case e.crdb && gerr == nil: // nothing is prepared there
		case e.yb: // it may plan the statement again by itself
			t.Logf("in the caller's transaction: %v", gerr)
		default:
			t.Fatalf("in the caller's transaction: %v", gerr)
		}
		if err := get(nil); err != nil {
			t.Fatal(err)
		}
		checkPrepared(t, ctx, db, 256)
		sameRows(t, k.rows(t, plain), []row{{1, 10}, {2, 20}, {3, 30}})
	})
}

// A call after which the server closed the connection reports the connection's loss along with what the server
// said, inside a transaction or not: the runtime then takes the transaction for gone with it, as after pgx's
// unexpected EOF, rather than for a statement's failure that a savepoint could undo.
func TestSequentialConnectionClosedUnderACall(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _, _ *sql.DB) {
		if e.crdb {
			t.Skip("needs pg_terminate_backend of its own backend")
		}
		ctx := ctxT(t)
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		end := stmtDesc("EndSession", "SELECT pg_terminate_backend(pg_backend_pid())", "", 0)
		for _, inTx := range []bool{false, true} {
			db, _ := onePool(t, e, 0)
			var tc *genrt.TxStmtCache
			if inTx {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				tc = genrt.NewTxStmtCache(tx)
			}
			_, err := seqRows(ctx, db, tc, cache, end)
			if pgCode(err) != "57P01" || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("in a transaction %v: %v", inTx, err)
			}
		}
	})
}

// streamRows is the size of the result TestSequentialRowsStream reads: some 700 KB of messages, far past what the
// connection buffers hold, and few enough rows for a run under the race detector to take seconds.
const streamRows = 20000

// Rows are read as they arrive: a large result streams, a failure in the middle of it is the iteration's, and
// the connection is clean afterwards, as after rows closed early.
func TestSequentialRowsStream(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		series := stmtDesc("Series", "SELECT g, 10 % (",
			"::int - g) FROM generate_series(1, "+strconv.Itoa(streamRows)+") AS g", 1)
		count := func(limit int, early int) (int, error) {
			in := genrt.RenderInput{}
			rows, call, err := cache.Query(ctx, db, nil, true, genrt.MakeVariantKey(series.StmtID, 0, 0, 0),
				series.StmtID, genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, series, &in, limit)
			if err != nil {
				return 0, err
			}
			defer genrt.ReleaseRows(nil, 0, &rows, &call, nil)
			got := 0
			for rows.Next() && got != early {
				var g, q int64
				if err := rows.Scan(&g, &q); err != nil {
					return got, err
				}
				if g != int64(got+1) {
					return got, fmt.Errorf("row %d is %d", got+1, g)
				}
				got++
			}
			return got, rows.Err()
		}
		// past the last row, and within 2^24: CockroachDB would read a larger int as a float (TypedArgs)
		const past = streamRows + 1
		for range 3 {
			turns, _, err := n.measure(func() error {
				got, err := count(past, -1)
				if err == nil && got != streamRows {
					err = fmt.Errorf("%d rows", got)
				}
				return err
			})
			if err != nil || turns != 1 {
				t.Fatalf("%d turns, %v", turns, err)
			}
		}
		if got, err := count(past, 10); err != nil || got != 10 {
			t.Fatalf("closed early after %d rows: %v", got, err)
		}
		// PostgreSQL sends every row before the failing one; CockroachDB may fail before sending the last of them
		const half = streamRows / 2
		if got, err := count(half+1, -1); pgCode(err) != "22012" || got > half || got < half && !e.crdb {
			t.Fatalf("failing in the middle: %d rows, %v", got, err)
		}
		if got, err := count(1, -1); pgCode(err) != "22012" || got != 0 {
			t.Fatalf("failing at the first row: %d rows, %v", got, err)
		}
		cctx, cancel := context.WithCancel(ctx)
		in := genrt.RenderInput{}
		rows, call, err := cache.Query(cctx, db, nil, true, genrt.MakeVariantKey(series.StmtID, 0, 0, 0), series.StmtID,
			genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, series, &in, past)
		if err != nil {
			t.Fatal(err)
		}
		rows.Next()
		cancel()
		for rows.Next() { // stops at the cancellation, or at the end of what was buffered
		}
		genrt.ReleaseRows(nil, 0, &rows, &call, nil)
		poolIdle(t, db)
		if got, err := count(past, -1); err != nil || got != streamRows {
			t.Fatalf("after a cancelled stream: %d rows, %v", got, err)
		}
	})
}

// Results are read in the text format, which session settings can make inexact (settings.go): a call reads
// exactly what pgx reads, checking the settings ahead of it in the same write, once and again after anything
// the driver does not see into. When they do not allow exact results the call runs as pgx runs it, and a write
// it carries runs once.
func TestSequentialResultsUnderSessionSettings(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		table := newTable(t, shared, "CREATE TABLE %s (id int primary key, f float8, b bytea, ts timestamptz)")
		f, b, ts := 0.1+0.2, []byte{0, 1, 0xfe, '\\'}, time.Date(2024, 2, 29, 12, 34, 56, 789123000, time.UTC)
		if _, err := shared.ExecContext(ctx, "INSERT INTO "+table+" VALUES (1, $1, $2, $3)", f, b, ts); err != nil {
			t.Fatal(err)
		}
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		read := stmtDesc("SettingsRead", "SELECT f, b, ts FROM "+table+" WHERE id = ", "", 1)
		bump := stmtDesc("SettingsBump", "UPDATE "+table+" SET f = f + 1 WHERE id = ", " RETURNING f", 1)
		check := func(what string, tc *genrt.TxStmtCache, wantTurns int64) {
			t.Helper()
			var got [][]any
			turns, _, err := n.measure(func() (err error) {
				got, err = seqRows(ctx, db, tc, cache, read, 1)
				return err
			})
			if err != nil || len(got) != 1 {
				t.Fatalf("%s: %v %v", what, got, err)
			}
			if got[0][0] != f || !reflect.DeepEqual(got[0][1], b) || !got[0][2].(time.Time).Equal(ts) {
				t.Fatalf("%s: read %v, want %v %v %v", what, got[0], f, b, ts)
			}
			if wantTurns > 0 && turns != wantTurns {
				t.Fatalf("%s: %d turns, want %d", what, turns, wantTurns)
			}
		}
		set := func(x interface {
			ExecContext(context.Context, string, ...any) (sql.Result, error)
		}, setting string,
		) bool {
			t.Helper()
			if _, err := x.ExecContext(ctx, setting); err != nil {
				t.Logf("%s: %v", setting, err)
				return false
			}
			return true
		}
		check("checked once", nil, 1)
		check("known", nil, 1)
		if set(db, "SET extra_float_digits = 0") {
			check("inexact", nil, 0)
			// a write behind the failed check runs once, as pgx runs it
			got, err := seqRows(ctx, db, nil, cache, bump, 1)
			if err != nil || len(got) != 1 || got[0][0] != f+1 {
				t.Fatalf("a write under inexact settings: %v %v", got, err)
			}
			f++
			check("still inexact", nil, 0)
			set(db, "RESET extra_float_digits")
			check("exact again", nil, 1)
		}
		if set(db, "SET bytea_output = 'escape'") {
			check("escape", nil, 1) // read in-band: escape is decoded
			set(db, "RESET bytea_output")
		}
		if set(db, "SET DateStyle = 'German'") {
			check("German", nil, 0)
			set(db, "RESET DateStyle")
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if set(tx, "SET LOCAL extra_float_digits = 0") {
			check("inexact in a transaction", genrt.NewTxStmtCache(tx), 0)
			if _, err := tx.ExecContext(ctx, "SELECT 1"); err != nil {
				t.Fatalf("the transaction is not usable: %v", err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		check("after the transaction", nil, 1)
		// a pipeline that returns no rows does not check the settings: one that names one leaves them unknown
		f = 1.0 / 3 // f+1 is no longer one that 15 digits write exactly
		if _, err := shared.ExecContext(ctx, "UPDATE "+table+" SET f = $1", f); err != nil {
			t.Fatal(err)
		}
		eng := genrt.EnginePostgres
		if e.crdb {
			eng = genrt.EngineCockroachDB
		}
		setIn := stmtDesc("SettingsSetInPipeline", "SELECT set_config('extra_float_digits', '0', false) WHERE 1 = ",
			"", 1)
		p := genrt.NewPipeline(ctx, db, cache, nil, false, eng)
		args := genrt.AcquireArgsCap(1)
		*args = append(*args, 1)
		p.QueueExec(setIn.StmtID, setIn, genrt.RenderInput{}, genrt.MakeVariantKey(setIn.StmtID, 0, 0, 0), nil, args,
			nil)
		if err := p.Flush(); err != nil {
			t.Logf("set_config in a pipeline: %v", err)
			return
		}
		if st := cache.Stats(); st.WirePipelines != 1 {
			t.Fatalf("the pipeline did not run in one round trip: %+v", st)
		}
		check("inexact after a pipeline", nil, 0)
		// nor does what a statement the application prepared runs
		st, err := db.PrepareContext(ctx, "SELECT set_config('extra_float_digits', $1, false)")
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if _, err := st.ExecContext(ctx, "1"); err != nil {
			t.Fatal(err)
		}
		check("exact after a prepared statement's Exec", nil, 0)
		rows, err := st.QueryContext(ctx, "0")
		if err != nil {
			t.Fatal(err)
		}
		_ = rows.Close()
		check("inexact after a prepared statement's Query", nil, 0)
		// nor does a call of sqlgen's own whose text names a setting
		set(db, "RESET extra_float_digits")
		check("exact again, checked", nil, 1)
		setCall := stmtDesc("SettingsSetInACall", "SELECT set_config('extra_float_digits', ", ", false)", 1)
		if _, err := seqRows(ctx, db, nil, cache, setCall, "0"); err != nil {
			t.Fatal(err)
		}
		check("inexact after a call that names a setting", nil, 0)
	})
}

// A call that fails after the server answered part of its write (here the Parse of a statement prepared on the
// connection for the first time, its table gone) reads the rest of the answer: the connection is the one the next
// call runs on, in one turn, not one database/sql had to replace.
func TestSequentialFailureLeavesTheConnectionInUse(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		table := newTable(t, shared, "CREATE TABLE %s (id int primary key)")
		read := stmtDesc("FailingParse", "SELECT count(*) FROM "+table+" WHERE id > ", "", 1)
		backend := func() string {
			var pid string
			err := db.QueryRowContext(ctx, "SELECT pg_backend_pid()::text", pgx.QueryExecModeSimpleProtocol).Scan(&pid)
			if err != nil {
				t.Fatal(err)
			}
			return pid
		}
		before := backend()
		if _, err := seqRows(ctx, db, nil, cache, read, 0); err != nil { // cold: unnamed
			t.Fatal(err)
		}
		if _, err := shared.ExecContext(ctx, "DROP TABLE "+table); err != nil {
			t.Fatal(err)
		}
		if _, err := seqRows(ctx, db, nil, cache, read, 0); pgCode(err) != "42P01" { // hot: Close, Parse, Bind
			t.Fatalf("the call on the dropped table: %v", err)
		}
		other := stmtDesc("AfterFailingParse", "SELECT ", "::int", 1)
		turns, _, err := n.measure(func() error { _, err := seqRows(ctx, db, nil, cache, other, 1); return err })
		if err != nil || turns != 1 {
			t.Fatalf("the next call: %d turns, %v", turns, err)
		}
		if after := backend(); after != before {
			t.Fatalf("the connection was replaced: backend %s, then %s", before, after)
		}
	})
}

// A large argument runs in-band like any other, and the connection lets go of it afterwards.
func TestSequentialLargeArgument(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _, _ *sql.DB) {
		ctx := ctxT(t)
		db, n := onePool(t, e, 0)
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		length := stmtDesc("LargeArgument", "SELECT length(", "::text)", 1)
		held := func() (n int) {
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.Raw(func(dc any) error { n = pgxwire.HeldArgBytes(dc); return nil })
			return n
		}
		call := func(size int) (turns int64) {
			var got [][]any
			turns, _, err := n.measure(func() (err error) {
				got, err = seqRows(ctx, db, nil, cache, length, strings.Repeat("x", size))
				return err
			})
			if err != nil || len(got) != 1 || got[0][0] != int64(size) || held() > 64<<10 {
				t.Fatalf("%d bytes: %v, %v, %d bytes held", size, got, err, held())
			}
			return turns
		}
		for _, size := range []int{1 << 17, 3} {
			if turns := call(size); turns != 1 {
				t.Fatalf("%d bytes in %d turns", size, turns)
			}
		}
		// declined before it is sent (settings known not to allow exact results: the first call found out), it is not
		// kept either
		if _, err := db.ExecContext(ctx, "SET extra_float_digits = 0"); err != nil {
			t.Fatal(err)
		}
		call(1 << 17)
		call(1 << 17)
		// a failing exec run in-band returns the server's error
		fails := stmtDesc("FailingExec", "SELECT 1 / (", "::int - 1)", 1)
		in := genrt.RenderInput{}
		_, err := cache.Exec(ctx, db, nil, true, genrt.MakeVariantKey(fails.StmtID, 0, 0, 0), fails.StmtID,
			genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, fails, &in, 1)
		if pgCode(err) != "22012" {
			t.Fatalf("a failing exec: %v", err)
		}
	})
}

// Rows of an empty result that the application leaves open end there, whatever runs on the connection next.
func TestSequentialEmptyRowsLeftOpen(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _, _ *sql.DB) {
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		series := stmtDesc("EmptyThenSome", "SELECT g FROM generate_series(1, ", ") AS g", 1)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		tc := genrt.NewTxStmtCache(tx)
		query := func(n int) *sql.Rows {
			in := genrt.RenderInput{}
			rows, call, err := cache.Query(ctx, db, tc, true, genrt.MakeVariantKey(series.StmtID, 0, 0, 0),
				series.StmtID, genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, series, &in, n)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { genrt.ReleaseRows(nil, 0, &rows, &call, nil) })
			return rows
		}
		empty, some := query(0), query(3)
		if empty.Next() {
			t.Fatal("the empty result has a row")
		}
		var got []int64
		for some.Next() {
			var g int64
			if err := some.Scan(&g); err != nil {
				t.Fatal(err)
			}
			got = append(got, g)
		}
		if err := some.Err(); err != nil || !slices.Equal(got, []int64{1, 2, 3}) {
			t.Fatalf("the next result: %v %v", got, err)
		}
	})
}

// What pgx runs as it always did: the application's own SQL, an Exec without arguments, arguments whose text
// means another value than pgx binds, raw bytes, and every call of a connection configured for a pooler. Such
// statements are never prepared in-band.
func TestSequentialLeftToPgx(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, _ *sql.DB) {
		ctx := ctxT(t)
		table := newTable(t, shared, "CREATE TABLE %s (id int primary key, r real, b bytea)")
		if _, err := shared.ExecContext(ctx, "INSERT INTO "+table+" VALUES (1, 0.5, '\\x01')"); err != nil {
			t.Fatal(err)
		}
		byReal := stmtDesc("ByReal", "SELECT id FROM "+table+" WHERE r = ", "", 1)
		byBytes := stmtDesc("ByBytes", "SELECT id FROM "+table+" WHERE b = ", "", 1)
		touch := stmtDesc("Touch", "UPDATE "+table+" SET r = r", "", 0)
		for _, mode := range []pgx.QueryExecMode{0, pgx.QueryExecModeExec} {
			db, _ := onePool(t, e, mode)
			cache := genrt.NewStmtCache()
			t.Cleanup(func() { _ = cache.Close() })
			for range 3 {
				for _, c := range []struct {
					desc *genrt.QueryDescriptor
					arg  any
				}{{byReal, float32(0.5)}, {byBytes, []byte{1}}} {
					got, err := seqRows(ctx, db, nil, cache, c.desc, c.arg)
					if err != nil || len(got) != 1 {
						t.Fatalf("%s: %v %v", c.desc.Name, got, err)
					}
				}
				in := genrt.RenderInput{}
				if _, err := cache.Exec(ctx, db, nil, true, genrt.MakeVariantKey(touch.StmtID, 0, 0, 0), touch.StmtID,
					genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, touch, &in); err != nil {
					t.Fatal(err)
				}
			}
			if driver, server := preparedOn(t, ctx, db); len(driver) != 0 || len(server) != 0 {
				t.Fatalf("mode %v: the driver holds %v, the server %v", mode, driver, server)
			}
		}
	})
}

// scanTargets are the Go values generated code scans a column into.
func scanTargets() []any {
	return []any{new(any), new(string), new([]byte), new(int64), new(int32), new(float64), new(float32), new(bool),
		new(time.Time), new(sql.NullString), new(sql.NullInt64), new(sql.NullFloat64), new(sql.NullBool),
		new(sql.NullTime), new(*string), new(*int64), new(*time.Time), new(sql.Null[[]byte])}
}

// Every column type reaches every scan target as the same Go value (or the same refusal) through a sequential call
// as through pgx's stdlib driver, inside a transaction or not, cold and prepared.
func TestSequentialResultsMatchThePlainDriver(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		ctx := ctxT(t)
		cols := []string{
			"1::int2", "2::int4", "3::int8", "1.5::float4", "2.25::float8", "true", "false", "0.1::float4",
			"(0.1 + 0.2)::float8", "'NaN'::float8", "'-Infinity'::float4", "1e308::float8", "5e-324::float8",
			`'\xdeadbeef'::bytea`, `''::bytea`, "'héllo'::text", "''::text", "'abc'::varchar(5)", "'ab'::char(4)",
			"'x'::name", "'2024-02-29 12:34:56.789123+00'::timestamptz", "'2024-02-29 12:34:56.789123'::timestamp",
			"'2024-02-29'::date", "'0001-01-01'::date", "'12:34:56'::time", "12.34::numeric",
			"123456789012345678901234567890.123456789::numeric", "'NaN'::numeric", `'{"a": [1, 2.5, null]}'::jsonb`,
			`'{"a": 1}'::json`, "'123e4567-e89b-12d3-a456-426614174000'::uuid", "NULL::text", "NULL::int8",
			"NULL::timestamptz", "NULL::bytea", "5::oid", "(-9223372036854775807 - 1)::int8",
			"9223372036854775807::int8", "'1 day 02:03:04'::interval", "'-1 year 2 mons'::interval",
			"'{1,2,NULL}'::int8[]", `'{"a b","c\"d",NULL}'::text[]`, "'{1.5,2.25}'::float8[]",
			"'{2024-02-29}'::date[]", "'1'::int8", "'t'::bool", "'12'::text", "'2024-02-29 12:34:56'::text",
		}
		if !e.crdb {
			cols = append(cols, "'infinity'::timestamptz", "'-infinity'::date", "'7'::xid", "'8'::cid",
				"'(1,2)'::point", "'{{1,2},{3,4}}'::int4[]", "'[1,5)'::int4range", "'1.5'::money")
		}
		if !e.crdb && !e.yb {
			cols = append(cols, "'<a/>'::xml")
		}
		desc := stmtDesc("AllTypes", "SELECT "+strings.Join(cols, ", ")+" WHERE ", "::int = 1", 1)
		read := func(rows *sql.Rows, target int) ([]any, []string) {
			t.Helper()
			defer rows.Close()
			if !rows.Next() {
				t.Fatalf("no row: %v", rows.Err())
			}
			vals, errs := make([]any, len(cols)), make([]string, len(cols))
			for i := range cols {
				ptrs := make([]any, len(cols))
				for j := range ptrs {
					ptrs[j] = new(any)
				}
				ptrs[i] = scanTargets()[target]
				if err := rows.Scan(ptrs...); err != nil {
					errs[i] = "refused"
					continue
				}
				vals[i] = reflect.ValueOf(ptrs[i]).Elem().Interface()
			}
			return vals, errs
		}
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		for target := range scanTargets() {
			q := desc.Segments[0] + "$1" + desc.Segments[1]
			pr, err := plain.QueryContext(ctx, q, 1)
			if err != nil {
				t.Fatal(err)
			}
			want, wantErr := read(pr, target)
			for _, inTx := range []bool{false, true} {
				var tc *genrt.TxStmtCache
				var tx *sql.Tx
				if inTx {
					if tx, err = db.BeginTx(ctx, nil); err != nil {
						t.Fatal(err)
					}
					tc = genrt.NewTxStmtCache(tx)
				}
				in := genrt.RenderInput{}
				rows, call, err := cache.Query(ctx, db, tc, true, genrt.MakeVariantKey(desc.StmtID, 0, 0, 0),
					desc.StmtID,
					genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, desc, &in, 1)
				if err != nil {
					t.Fatal(err)
				}
				got, gotErr := read(rows, target)
				genrt.ReleaseRows(nil, 0, &rows, &call, nil)
				if tx != nil {
					_ = tx.Rollback()
				}
				for i := range cols {
					if gotErr[i] != wantErr[i] || !sameScanned(got[i], want[i]) {
						t.Errorf("%s into %T (tx %v): pgxwire %T(%v) %s, pgx %T(%v) %s", cols[i],
							scanTargets()[target], inTx, got[i], got[i], gotErr[i], want[i], want[i], wantErr[i])
					}
				}
			}
		}
	})
}

// sameScanned compares scanned values: times by instant and location name, floats bit for bit but any NaN as
// any other (the server's binary NaN and Go's parsed one differ in their payload).
func sameScanned(a, b any) bool {
	sameFloat := func(x, y float64) bool {
		return math.IsNaN(x) && math.IsNaN(y) || math.Float64bits(x) == math.Float64bits(y)
	}
	switch x := a.(type) {
	case time.Time:
		y, ok := b.(time.Time)
		return ok && x.Equal(y) && x.Location().String() == y.Location().String()
	case float64:
		y, ok := b.(float64)
		return ok && sameFloat(x, y)
	case float32:
		y, ok := b.(float32)
		return ok && sameFloat(float64(x), float64(y))
	case sql.NullFloat64:
		y, ok := b.(sql.NullFloat64)
		return ok && x.Valid == y.Valid && sameFloat(x.Float64, y.Float64)
	}
	return reflect.DeepEqual(a, b)
}
