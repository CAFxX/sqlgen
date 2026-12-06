package integration

// One placeholder per parameter on the $N engines (DOCS.md, parameters): the mentions of a repeated parameter
// share one $N only when the server types every mention alike. These tests pin, on the real servers, the
// hazards that make the gate necessary and that the gate never shares across them, and that what the
// statements return is the same shared and unshared, on every path.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// sentRecorder records the statements a pgx pool sends and how many arguments each one takes.
type sentRecorder struct {
	mu   sync.Mutex
	sent map[string]int
}

func (r *sentRecorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sent == nil {
		r.sent = map[string]int{}
	}
	n := 0
	for _, a := range data.Args {
		if !strings.HasPrefix(fmt.Sprintf("%T", a), "pgx.") { // the result formats pgx's stdlib passes
			n++
		}
	}
	r.sent[data.SQL] = n
	return ctx
}

func (r *sentRecorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// args returns how many arguments the statement that starts with prefix took (-1: not sent).
func (r *sentRecorder) args(prefix string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	for q, n := range r.sent {
		if strings.HasPrefix(q, prefix) {
			return n
		}
	}
	return -1
}

// sharePools opens a plain pgx pool and a pgxwire one on e's database, both recording what they send, in
// the session time zone America/New_York (so that timestamp and timestamptz differ).
func sharePools(t *testing.T, e engine) (plain, wire *sql.DB, rec *sentRecorder) {
	t.Helper()
	cfg, err := pgx.ParseConfig(e.dsn)
	if err != nil {
		t.Fatal(err)
	}
	rec = &sentRecorder{}
	cfg.Tracer = rec
	cfg.RuntimeParams["timezone"] = "America/New_York"
	plain, wire = sql.OpenDB(stdlib.GetConnector(*cfg)), sql.OpenDB(pgxwire.Connector(cfg))
	t.Cleanup(func() { _ = plain.Close(); _ = wire.Close() })
	return plain, wire, rec
}

func engineKind(e engine) rt.Engine {
	if e.family == famCockroach {
		return rt.EngineCockroachDB
	}
	return rt.EnginePostgres
}

// shareStmt registers a SELECT whose segments surround mentions of parameters: param[k] is the Slot.Param
// of mention k (0 for a parameter mentioned once).
func shareStmt(e engine, name string, segments []string, param ...uint8) *rt.QueryDescriptor {
	d := &rt.QueryDescriptor{Name: name, StmtVerb: rt.VerbSelect, Segments: segments}
	for _, p := range param {
		d.Slots = append(d.Slots, rt.Slot{Kind: rt.SlotScalar, Param: p})
		d.SharedParams = max(d.SharedParams, p)
	}
	return rt.RegisterDescriptor(engineKind(e), d)
}

type hazardCase struct {
	name   string
	a, b   string // the column types the two mentions meet
	val    any
	merged int    // the gate shares them: 1 always, 0 never (the server types them apart), -1 as the server types them
	forced string // what sharing them anyway does on PostgreSQL: "rows=<n>" or an error substring
}

var hazardCases = []hazardCase{
	{"real and double", "real", "double precision", 0.1, 0, "rows=0"},
	{"timestamp and timestamptz", "timestamp", "timestamptz", time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC), 0, "rows=0"},
	{"text and jsonb", "text", "jsonb", `{"a": 1}`, 0, "operator does not exist"},
	{"text and bigint", "text", "bigint", "5", 0, "operator does not exist"},
	{"bigint and bigint", "bigint", "bigint", int64(5), 1, "rows=1"},
	{"text and varchar", "text", "varchar(10)", "x", -1, "rows=1"},
	{"int4 and int8", "int4", "int8", int64(5), -1, "rows=1"},
	{"numeric and float8", "numeric", "float8", 0.5, -1, "rows=1"},
}

// The gate on every $N engine: a parameter compared with two columns shares its $N exactly when the server
// types both mentions alike, and the statement finds the row either way, sequentially (outside and inside a
// transaction, plain pgx and pgxwire) and in a single-round-trip pipeline. On PostgreSQL, sharing anyway
// silently loses the row (real / double precision, timestamp / timestamptz) or fails (text against jsonb or
// bigint), explicit casts included: the hazards the gate exists for.
func TestRealEngineShareGate(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, _ *sql.DB) {
		if !e.isPG() {
			t.Skip("the ? engines take one argument per placeholder")
		}
		plain, wire, rec := sharePools(t, e)
		ctx := ctxT(t)
		for _, hc := range hazardCases {
			if e.family == famCockroach && hc.b == "jsonb" {
				continue // CockroachDB compares jsonb with a string constant: no hazard to pin
			}
			table := makeTable(t, plain, "sg_share", "CREATE TABLE %s (a "+hc.a+", b "+hc.b+")")
			mustExec(t, plain, "INSERT INTO "+table+" (a, b) VALUES ($1, $2)", hc.val, hc.val)
			for _, cast := range []bool{false, true} {
				if cast && hc.forced != "rows=0" {
					continue // a cast makes the others work: only the silent hazards are pinned with casts
				}
				openA, closeA, openB, closeB := "", "", "", ""
				if cast {
					openA, closeA, openB, closeB = "CAST(", " AS "+hc.a+")", "CAST(", " AS "+hc.b+")"
				}
				head := fmt.Sprintf("SELECT count(*) FROM %s WHERE a = %s", table, openA)
				desc := shareStmt(e, "Hazard", []string{head, closeA + " AND b = " + openB, closeB}, 1, 1)
				key := rt.MakeVariantKey(desc.StmtID, 0, 0, 0)
				want := []int{2, 1}[max(hc.merged, 0)]
				if e.family == famCockroach {
					want = 2 // described on the wire path only (rt's describable)
				}
				for _, db := range []*sql.DB{plain, wire} {
					cache := rt.NewStmtCache()
					var n int64
					row, ms, err := cache.QueryRow(ctx, db, nil, false, key, desc.StmtID, 0, 0, nil, rt.DialectDollar, desc, &rt.RenderInput{}, hc.val, hc.val)
					if err == nil {
						err = row.Scan(&n)
						_ = ms.Release()
					}
					if err != nil || n != 1 {
						t.Fatalf("%s (cast %v): %d rows, %v", hc.name, cast, n, err)
					}
					if got := rec.args(head); got != want && (hc.merged >= 0 || got < 1 || got > 2) {
						t.Fatalf("%s (cast %v): the statement took %d arguments, want %d", hc.name, cast, got, want)
					}
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						t.Fatal(err)
					}
					tc := rt.NewTxStmtCache(tx)
					row, ms, err = rt.NewStmtCache().QueryRow(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, rt.DialectDollar, desc, &rt.RenderInput{}, hc.val, hc.val)
					if err == nil {
						err = row.Scan(&n)
						_ = ms.Release()
					}
					_ = tx.Rollback()
					if err != nil || n != 1 {
						t.Fatalf("%s (cast %v) in a transaction: %d rows, %v", hc.name, cast, n, err)
					}
				}
				// In a pipeline, against the same statement with one placeholder per mention: the same rows. (On
				// CockroachDB both find no row in the real column for a float64 0.1, sharing or not.)
				twin := shareStmt(e, "HazardTwin", desc.Segments, 0, 0)
				var res [2]string
				for k, d := range []*rt.QueryDescriptor{desc, twin} {
					p := rt.NewPipeline(ctx, wire, rt.NewStmtCache(rt.WithWire(rt.WireRequired)), nil, false, engineKind(e))
					args := rt.AcquireArgsCap(2)
					*args = append(*args, hc.val, hc.val)
					fut := rt.QueueSlice(p, d.StmtID, d, rt.RenderInput{}, rt.MakeVariantKey(d.StmtID, 0, 0, 0), nil, args, nil, func(r rt.RowScanner, n *int64) error { return r.Scan(n) })
					if err := p.Flush(); err != nil {
						t.Fatalf("%s (cast %v) in a pipeline: %v", hc.name, cast, err)
					}
					got, err := fut.Get()
					res[k] = fmt.Sprint(got, err)
				}
				if res[0] != res[1] || (e.family != famCockroach && res[0] != "[1] <nil>") {
					t.Fatalf("%s (cast %v) in a pipeline: %s, with one placeholder per mention %s", hc.name, cast, res[0], res[1])
				}
				if e.family == famPostgres {
					forced := rt.BuildComposedSQL(desc, &rt.RenderInput{Share: 1}, rt.DialectDollar)
					var n int64
					err := plain.QueryRowContext(ctx, forced, hc.val).Scan(&n)
					got := fmt.Sprintf("rows=%d", n)
					if err != nil {
						got = err.Error()
					}
					if !strings.Contains(got, hc.forced) {
						t.Fatalf("%s (cast %v) shared anyway: %s, want %s", hc.name, cast, got, hc.forced)
					}
				}
			}
		}
	})
}
