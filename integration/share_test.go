package integration

// One placeholder per parameter on the $N engines (DOCS.md section 2.2): sqlgen-verify proves, against the
// real server, that every mention of a repeated parameter is typed alike before the share proof lets the
// generated code send it once. These tests pin on every $N engine that the proof refuses the hazards that make
// it necessary, that what it proves returns the same rows shared and unshared on every path, and (on
// PostgreSQL) what sharing a refused parameter anyway would do.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime/rt"
	"github.com/CAFxX/sqlgen/verify"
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

// hazardCase is a parameter compared with two columns.
type hazardCase struct {
	name   string
	a, b   string // the column types the two mentions meet
	goType string
	val    any
	cast   bool   // each mention is cast to its column's type
	proven int    // the proof shares it: 1 always, 0 never (the server types the mentions apart), -1 as the server types them
	forced string // what sharing it anyway does on PostgreSQL: "rows=<n>" or an error substring ("" not pinned)
}

var hazardCases = []hazardCase{
	{"real and double", "real", "double precision", "float64", 0.1, false, 0, "rows=0"},
	{"real and double, cast", "real", "double precision", "float64", 0.1, true, 0, "rows=0"},
	{"timestamp and timestamptz", "timestamp", "timestamptz", "time.Time", time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC), false, 0, "rows=0"},
	{"timestamp and timestamptz, cast", "timestamp", "timestamptz", "time.Time", time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC), true, 0, "rows=0"},
	{"text and jsonb", "text", "jsonb", "string", `{"a": 1}`, false, 0, "operator does not exist"},
	{"text and bigint", "text", "bigint", "string", "5", false, 0, "operator does not exist"},
	{"int4 and int8", "int4", "int8", "int64", int64(5), false, 0, "rows=1"},
	{"numeric and float8", "numeric", "float8", "float64", 0.5, false, 0, "rows=1"},
	{"text and varchar", "text", "varchar(10)", "string", "x", false, -1, ""},
	{"bigint and bigint", "bigint", "bigint", "int64", int64(5), false, 1, ""},
	{"text and text", "text", "text", "string", "x", false, 1, ""},
	{"timestamptz and timestamptz", "timestamptz", "timestamptz", "time.Time", time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC), false, 1, ""},
}

// hazardSQL is the statement of case k on table (whose columns a<k> and b<k> it compares): count(*) of the
// rows whose two columns both equal the parameter, with the segments around its two mentions (for a
// descriptor) and as the configuration writes it.
func hazardSQL(k int, table string) (segments []string, config string) {
	hc := hazardCases[k]
	openA, closeA, openB, closeB := "", "", "", ""
	if hc.cast {
		openA, closeA, openB, closeB = "CAST(", " AS "+hc.a+")", "CAST(", " AS "+hc.b+")"
	}
	head := fmt.Sprintf("SELECT count(*) AS n FROM %s WHERE a%d = %s", table, k, openA)
	segments = []string{head, fmt.Sprintf("%s AND b%d = %s", closeA, k, openB), closeB}
	config = fmt.Sprintf("SELECT count(*) AS n:int64 FROM %s WHERE a%d = %s:v:%s%s AND b%d = %s:v%s", table, k, openA, hc.goType, closeA, k, openB, closeB)
	return segments, config
}

// The share proof on every $N engine: sqlgen-verify proves a parameter compared with two columns exactly
// when the server types both mentions alike, never across the hazards (casts included); the statement then
// finds its row shared as proven and unshared, sequentially (outside and inside a transaction, plain pgx and
// pgxwire) and in a single-round-trip pipeline, sending one argument where it shares. On PostgreSQL, sharing a
// refused parameter anyway silently loses the row or fails: what the proof exists for.
func TestRealEngineShareProof(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, _ *sql.DB) {
		if !e.isPG() {
			t.Skip("the ? engines take one argument per placeholder")
		}
		plain, wire, rec := sharePools(t, e)
		ctx := ctxT(t)
		dir := t.TempDir()
		// one table, a column pair per case, one row holding every case's value (DDL is slow on YugabyteDB)
		var cols, names, marks []string
		var vals []any
		for k, hc := range hazardCases {
			cols = append(cols, fmt.Sprintf("a%d %s, b%d %s", k, hc.a, k, hc.b))
			names = append(names, fmt.Sprintf("a%d, b%d", k, k))
			marks = append(marks, fmt.Sprintf("$%d, $%d", 2*k+1, 2*k+2))
			vals = append(vals, hc.val, hc.val)
		}
		table := makeTable(t, plain, "sg_share", "CREATE TABLE %s ("+strings.Join(cols, ", ")+")")
		mustExec(t, plain, "INSERT INTO "+table+" ("+strings.Join(names, ", ")+") VALUES ("+strings.Join(marks, ", ")+")", vals...)
		var statements strings.Builder
		segments := make([][]string, len(hazardCases))
		for k := range hazardCases {
			var sqlText string
			segments[k], sqlText = hazardSQL(k, table)
			fmt.Fprintf(&statements, "  - name: H%d\n    kind: one\n    sql: %q\n", k, sqlText)
		}
		cfgPath := filepath.Join(dir, "sqlgen.yaml")
		cfg := "package: hz\ndialect: postgres\nshare_proof: hz.shares\nstatements:\n" + statements.String()
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
			t.Fatal(err)
		}
		findings, _, err := verify.Prove(ctx, cfgPath, e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range findings {
			if strings.Contains(f.Message, "share") {
				t.Errorf("finding about sharing before anything shares: %v", f)
			}
		}
		data, err := os.ReadFile(filepath.Join(dir, "hz.shares"))
		if err != nil {
			t.Fatal(err)
		}
		proof, err := plan.ParseShareProof(data)
		if err != nil {
			t.Fatal(err)
		}

		for k, hc := range hazardCases {
			_, proven := proof[fmt.Sprintf("H%d", k)]
			if hc.proven >= 0 && proven != (hc.proven == 1) {
				t.Errorf("%s: proven %v, want %v", hc.name, proven, hc.proven == 1)
				continue
			}
			param := uint8(0)
			if proven {
				param = 1
			}
			desc := shareStmt(e, fmt.Sprintf("Hazard%d", k), segments[k], param)
			args := []any{hc.val, hc.val}
			if proven {
				args = args[:1]
			}
			for _, db := range []*sql.DB{plain, wire} {
				for _, inTx := range []bool{false, true} {
					n, err := hazardCount(ctx, db, desc, inTx, args)
					if err != nil || n != 1 {
						t.Fatalf("%s (proven %v, transaction %v): %d rows, %v", hc.name, proven, inTx, n, err)
					}
				}
				if got := rec.args(segments[k][0]); got != len(args) {
					t.Fatalf("%s: the statement took %d arguments, want %d", hc.name, got, len(args))
				}
			}
			// In a pipeline, against the statement with one placeholder per mention: the same rows.
			twin := shareStmt(e, fmt.Sprintf("HazardTwin%d", k), segments[k], 0)
			shared, err := hazardPipelineCount(ctx, wire, e, desc, args)
			if err != nil {
				t.Fatalf("%s in a pipeline: %v", hc.name, err)
			}
			unshared, err := hazardPipelineCount(ctx, wire, e, twin, []any{hc.val, hc.val})
			if err != nil || shared != unshared || (e.family != famCockroach && shared != 1) {
				t.Fatalf("%s in a pipeline: %d rows, with one placeholder per mention %d (%v)", hc.name, shared, unshared, err)
			}
			if e.family != famPostgres || proven || hc.forced == "" {
				continue
			}
			forced := rt.BuildComposedSQL(shareStmt(e, fmt.Sprintf("Forced%d", k), segments[k], 1), nil, rt.DialectDollar)
			var n int64
			got := ""
			if err := plain.QueryRowContext(ctx, forced, hc.val).Scan(&n); err != nil {
				got = err.Error()
			} else {
				got = fmt.Sprintf("rows=%d", n)
			}
			if !strings.Contains(got, hc.forced) {
				t.Fatalf("%s shared anyway: %s, want %s", hc.name, got, hc.forced)
			}
		}
	})
}

// shareStmt registers a SELECT of the $N dialect whose segments surround two mentions of one parameter, with
// the Slot.Param param (0: one placeholder per mention).
func shareStmt(e engine, name string, segments []string, param uint8) *rt.QueryDescriptor {
	d := &rt.QueryDescriptor{Name: name, StmtVerb: rt.VerbSelect, Segments: segments}
	for range len(segments) - 1 {
		d.Slots = append(d.Slots, rt.Slot{Kind: rt.SlotScalar, Param: param})
	}
	return rt.RegisterDescriptor(engineKind(e), d)
}

// hazardCount runs desc with args on the sequential path, in a transaction of db when inTx.
func hazardCount(ctx context.Context, db *sql.DB, desc *rt.QueryDescriptor, inTx bool, args []any) (int64, error) {
	var tc *rt.TxStmtCache
	if inTx {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return 0, err
		}
		defer func() { _ = tx.Rollback() }()
		tc = rt.NewTxStmtCache(tx)
	}
	key := rt.MakeVariantKey(desc.StmtID, 0, 0, 0)
	row, ms, err := rt.NewStmtCache().QueryRow(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, rt.DialectDollar, desc, &rt.RenderInput{}, args...)
	if err != nil {
		return 0, err
	}
	defer func() { _ = ms.Release() }()
	var n int64
	return n, row.Scan(&n)
}

// hazardPipelineCount runs desc with args in a single-round-trip pipeline on wire.
func hazardPipelineCount(ctx context.Context, wire *sql.DB, e engine, desc *rt.QueryDescriptor, args []any) (int64, error) {
	p := rt.NewPipeline(ctx, wire, rt.NewStmtCache(rt.WithWire(rt.WireRequired)), nil, false, engineKind(e))
	buf := rt.AcquireArgsCap(len(args))
	*buf = append(*buf, args...)
	fut := rt.QueueSlice(p, desc.StmtID, desc, rt.RenderInput{}, rt.MakeVariantKey(desc.StmtID, 0, 0, 0), nil, buf, nil, func(r rt.RowScanner, n *int64) error { return r.Scan(n) })
	if err := p.Flush(); err != nil {
		return 0, err
	}
	got, err := fut.Get()
	if err != nil || len(got) != 1 {
		return 0, fmt.Errorf("%v rows: %w", got, err)
	}
	return got[0], nil
}
