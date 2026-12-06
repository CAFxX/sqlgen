package integration

// A Go argument must mean the same thing on the single-round-trip path as on the sequential one, whatever
// type the server gives its placeholder. The sequential path describes the statement first and encodes each
// argument for the type the server reports (pgx, binary); the pipeline sends the arguments in text, without
// declared types, and the server parses them as the type it infers. Where the two disagree a row that is
// there is not found (or a different one is stored), so each column type is checked with values whose
// meaning depends on the type: a number that is not a float32 against a real column (CockroachDB keeps a
// REAL as a float64), a float32 against double precision, numeric, text and jsonb, an int64 against int2, a
// time with an offset against timestamp, ... A value one path refuses the other must refuse too. (An int64
// beyond an int2 and a []byte for a jsonb column, which the paths refuse with different errors, are not
// meanings to compare.)

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/integration/typq"
	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// atCase is a column type with the Go values stored in it (one row each) and the Go values it is probed with
// (compared with the column, or with ANY of its probe when anyOf).
type atCase struct {
	name, col string
	rows      []any
	probes    []any
	anyOf     bool
}

// atPrice is a named float type, which pgx binds as the float it is.
type atPrice float64

// atPtr returns a pointer to v.
func atPtr[T any](v T) *T { return &v }

var (
	atNY   = time.FixedZone("EST", -5*3600)
	atWall = time.Date(2024, 3, 1, 22, 30, 0, 123456000, time.UTC)
	// floats exactly halfway between two float32s: pgx rounds them to even, PostgreSQL their text to the
	// nearer one (1 + 2^-24 to 1 and 1.0000001)
	atTies = []float64{1 + 0x1p-24, 1 + 3*0x1p-24, 0.5 + 0x1p-25}
	atReal = []any{0.1, float32(0.1), 1.0 / 3, 16777217.0, int64(16777217), int32(16777217), uint64(16777217),
		atPrice(0.1), 1e300, -1e300, math.MaxFloat32 * 1.0000000001, 1e-45, 1e-50, math.Copysign(0, -1), math.NaN(),
		math.Inf(1), 3.4028235677973366e38, float32(math.NaN()), float32(math.Inf(-1)), atTies[0], atTies[1],
		atTies[2]}
	atCases = []atCase{
		{"real", "real", atReal, append([]any{float32(1.0 / 3), int64(1), 2.5}, atReal...), false},
		{"realAny", "real", []any{0.1, 1.0 / 3}, []any{[]float64{0.1}, []float64{1.0 / 3, 2}, []float32{0.1},
			[]int64{16777217}}, true},
		// lists of pointers and of Null types, with NULL elements
		{"realNullAny", "real", []any{0.1, atTies[0]}, []any{[]*float64{atPtr(0.1), nil}, []sql.NullFloat64{{},
			{Float64: 0.1, Valid: true}}, []sql.Null[float64]{{V: atTies[0], Valid: true}},
			[]*float64{atPtr(atTies[1])}}, true},
		{"doubleNullAny", "double precision", []any{float64(float32(0.1))}, []any{[]*float32{atPtr(float32(0.1)), nil},
			[]sql.Null[float32]{{V: 0.1, Valid: true}}, []sql.NullFloat64{{Float64: 0.1, Valid: true}, {}}}, true},
		{"realArray", "real[]", []any{[]float64{0.1, 1.0 / 3}, []float32{0.1}, atTies, []*float64{atPtr(0.1), nil},
			[]sql.NullFloat64{{Float64: atTies[1], Valid: true}, {}}}, []any{[]float64{0.1, 1.0 / 3}, []float32{0.1},
			atTies}, false},
		{"double", "double precision", []any{0.1, float32(0.1), 1.0 / 3, float32(math.Inf(1)), float32(math.NaN()),
			float32(1e-45)}, []any{0.1, float32(0.1), 1.0 / 3, float32(1.0 / 3), int64(1), float32(1e-45)}, false},
		{"doubleArray", "double precision[]", []any{[]float32{0.1, 1.5}, []*float32{atPtr(float32(0.1)), nil},
			[]sql.NullFloat64{{Float64: 0.1, Valid: true}, {}}, []sql.Null[float32]{{V: 0.1, Valid: true}}},
			[]any{[]float32{0.1, 1.5}, []float64{float64(float32(0.1)), 1.5}}, false},
		{"numeric", "numeric(30,20)", []any{0.1, float32(0.1), "12.345", int64(7)}, []any{0.1, float32(0.1), "12.345",
			int64(7), 7.0}, false},
		// (stored, a float beyond 1e20 reads back alike but is written otherwise on CockroachDB: DOCS divergence 6)
		{"numericAny", "numeric", []any{float32(0.1), float32(1e-45), 0.1, 1.0 / 3, 5e-324}, []any{float32(0.1),
			float32(3.4e38), float32(1e-45), 0.1, 1e300, 1.0 / 3, 5e-324}, false},
		// (a float that is not an integer: pgx truncates it, the server refuses its text; DOCS divergence 6)
		{"int8Float", "int8", []any{float32(2), float32(16777216)}, []any{float32(2), float32(16777216)}, false},
		{"jsonbNumber", "jsonb", []any{0.1, float32(0.1)}, []any{0.1, float32(0.1)}, false},
		{"int2", "int2", []any{int64(-7), int16(300)}, []any{int64(-7), int32(-7), int16(-7), int16(300), 300.0},
			false},
		{"int4", "int4", []any{int64(-7), int32(70000)}, []any{int64(-7), int32(70000), int16(-7), int64(70000),
			70000.0}, false},
		{"int8", "int8", []any{int64(-7), int64(1 << 40)}, []any{int64(-7), int32(-7), int64(1 << 40), 1099511627776.0},
			false},
		{"date", "date", []any{atWall, time.Date(2024, 3, 1, 23, 30, 0, 0, atNY)}, []any{atWall, time.Date(2024, 3, 1,
			23, 30, 0, 0, atNY), "2024-03-01"}, false},
		{"timestamp", "timestamp", []any{atWall, time.Date(2024, 3, 1, 22, 30, 0, 0, atNY)}, []any{atWall,
			time.Date(2024, 3, 1, 22, 30, 0, 0, atNY), "2024-03-01 22:30:00.123456"}, false},
		{"timestamptz", "timestamptz", []any{atWall, time.Date(2024, 3, 1, 22, 30, 0, 0, atNY)}, []any{atWall,
			time.Date(2024, 3, 1, 22, 30, 0, 0, atNY), time.Date(2024, 3, 2, 3, 30, 0, 0, time.UTC)}, false},
		{"uuid", "uuid", []any{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"}, []any{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
			"A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", [16]byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d,
				0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}}, false},
		{"bytea", "bytea", []any{[]byte{0, 1, 0xff}, []byte("a'b\\c")}, []any{[]byte{0, 1, 0xff}, []byte("a'b\\c"),
			"a'b\\c"}, false},
		{"jsonb", "jsonb", []any{`{"b": 2, "a": 1}`, map[string]any{"a": 1}}, []any{`{"a": 1, "b": 2}`, `{"a":1}`,
			map[string]any{"a": 1}}, false},
		{"text", "text", []any{`it's \ ü`, ""}, []any{`it's \ ü`, "", []byte("")}, false},
		{"bool", "bool", []any{true}, []any{true, false}, false},
		// non-empty lists of database/sql Null values (also behind pointers) are array literals (not probed
		// here, DOCS divergence 6: a text column, where pgx refuses them; json, where pgx stores the JSON of the
		// Go structs; an empty list for an array, which pgx stores as {} and the pipeline sends as JSON's [])
		{"textArray", "text[]", []any{
			atStrs, []sql.Null[string]{{V: "NULL", Valid: true}, {}},
			[]*sql.NullString{{String: "NULL", Valid: true}, nil}, []sql.NullString(nil),
			[]driver.Valuer{sql.NullInt64{Int64: 1, Valid: true}, sql.NullString{String: "x", Valid: true}},
		}, []any{atStrs}, false},
		{"textAnyNull", "text", []any{"NULL", "a,b", `q"u`, ""}, []any{
			atNullStrings("NULL"), atNullStrings("a,b"), atNullStrings(`q"u`), atNullStrings(""),
			atNullStrings("<nil>"),
		}, true},
		{"int8Array", "int8[]", []any{
			[]sql.NullInt64{{Int64: 1, Valid: true}, {}}, []sql.NullInt64(nil), []sql.Null[int32]{{V: 5, Valid: true}},
			[]sql.NullInt32{{Int32: -3, Valid: true}}, []sql.NullInt64{{}, {}}, atNullInt64s(20000),
		}, nil, false},
		{"float8NullArray", "float8[]", []any{[]sql.NullFloat64{
			{Float64: math.NaN(), Valid: true}, {Float64: math.Inf(1), Valid: true}, {Float64: math.Inf(-1),
				Valid: true},
			{Float64: math.Copysign(0, -1), Valid: true}, {Float64: 1e21, Valid: true}, {Float64: 1e300, Valid: true},
			{Float64: 5e-324, Valid: true}, {},
		}}, nil, false},
		{"realNullArray", "real[]", []any{
			[]sql.NullFloat64{{Float64: 1e300, Valid: true}}, []sql.NullFloat64{{Float64: 1e-50, Valid: true}},
			[]sql.Null[float32]{{V: 0.1, Valid: true}}, []sql.NullInt64{{Int64: 16777217, Valid: true}},
		}, nil, false},
		{"boolNullArray", "bool[]", []any{[]sql.NullBool{{Bool: true, Valid: true}, {}}}, nil, false},
		{"timestamptzNullArray", "timestamptz[]", []any{[]sql.NullTime{{Time: atWall, Valid: true}, {}}}, nil, false},
		{"timestampNullArray", "timestamp[]", []any{[]sql.NullTime{{Time: atWall.In(atNY), Valid: true}}}, nil, false},
		{"uuidNullArray", "uuid[]", []any{[]sql.Null[string]{{V: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", Valid: true}}},
			nil, false},
		{"numericNullArray", "numeric[]", []any{
			[]sql.NullFloat64{{Float64: 0.1, Valid: true}}, []sql.Null[float32]{{V: 0.1, Valid: true}},
		}, nil, false},
		// an empty list is JSON's [] (the array literal {} is a JSON object), a list of the user's own
		// driver.Valuers JSON (as an array literal, a real[] would store a tie otherwise than pgx)
		{"jsonList", "json", []any{[]sql.NullInt64{}, []sql.NullInt64(nil), []atValuer{{0.1}}}, nil, false},
		{"jsonbList", "jsonb", []any{[]sql.NullInt64{}, []sql.NullInt64(nil), []atValuer{{atTies[0]}}}, nil, false},
	}
	atStrs = atNullStrings("a,b", `q"u`, `b\s`, "{x}", "NULL", "null", "", " sp ", "<nil>", "ü'")
)

// atValuer is a driver.Valuer of the user's own.
type atValuer struct{ F float64 }

func (v atValuer) Value() (driver.Value, error) { return v.F, nil }

// atNullStrings returns ss as sql.NullStrings, "<nil>" as NULL.
func atNullStrings(ss ...string) []sql.NullString {
	out := make([]sql.NullString, len(ss))
	for i, s := range ss {
		out[i] = sql.NullString{String: s, Valid: s != "<nil>"}
	}
	return out
}

// atNullInt64s returns n sql.NullInt64s, every seventh NULL.
func atNullInt64s(n int) []sql.NullInt64 {
	out := make([]sql.NullInt64, n)
	for i := range out {
		out[i] = sql.NullInt64{Int64: int64(i), Valid: i%7 != 0}
	}
	return out
}

// atOutcome is what running one statement did, comparable across the ways of running it.
func atOutcome(n int64, err error) string {
	if err != nil {
		return "error"
	}
	return fmt.Sprint(n)
}

func TestRealEnginePGWireArgumentsMeanTheSameAsSequential(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL-protocol engines only")
		}
		ctx := ctxT(t)
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.RuntimeParams["timezone"] = "America/New_York" // timestamp and timestamptz differ
		plain, wire := sql.OpenDB(stdlib.GetConnector(*cfg)), sql.OpenDB(pgxwire.Connector(cfg))
		t.Cleanup(func() { _ = plain.Close(); _ = wire.Close() })
		eng := rt.EnginePostgres
		if e.family == famCockroach {
			eng = rt.EngineCockroachDB
		}

		// one table (and its twin, written by pipelines) with a column per case: DDL is slow on YugabyteDB
		var cols []string
		for _, c := range atCases {
			cols = append(cols, "v_"+c.name+" "+c.col)
		}
		ddl := "CREATE TABLE %s (id int primary key, " + strings.Join(cols, ", ") + ")"
		table, twin := makeTable(t, plain, "sg_at", ddl), makeTable(t, plain, "sg_at", ddl)

		for ci, c := range atCases {
			col := "v_" + c.name
			head, tail := "SELECT count(*) FROM "+table+" WHERE "+col+" = ", ""
			if c.anyOf {
				head, tail = head+"ANY(", ")"
			}
			count := atDescriptor(eng, c.name+"Count", head, tail)
			insert := rt.RegisterDescriptor(eng, &rt.QueryDescriptor{
				Name: "AtInsert" + c.name, StmtVerb: rt.VerbInsert, Segments: []string{"INSERT INTO " + twin +
					" (id, " + col + ") VALUES (", ", ", ")"},
				Slots: []rt.Slot{{Kind: rt.SlotScalar}, {Kind: rt.SlotScalar}},
			})

			// what is stored: the same rows (or the same refusal), whichever way they were written
			for i, v := range c.rows {
				_, errS := plain.ExecContext(ctx, "INSERT INTO "+table+" (id, "+col+") VALUES ($1, $2)", ci*100+i, v)
				p := rt.NewPipeline(ctx, wire, rt.NewStmtCache(rt.WithWire(rt.WireRequired)), nil, false, eng)
				args := rt.AcquireArgsCap(2)
				*args = append(*args, ci*100+i, v)
				p.QueueExec(insert.StmtID, insert, rt.RenderInput{}, rt.MakeVariantKey(insert.StmtID, 0, 0, 0), nil,
					args, nil)
				if errP := p.Flush(); (errS == nil) != (errP == nil) {
					t.Errorf("%s: storing %T %v: the sequential path %v, a pipeline %v", c.name, v, v, errS, errP)
				}
			}
			if got, want := atDump(t, plain, twin, col), atDump(t, plain, table, col); got != want {
				t.Errorf("%s: a pipeline stored %s, the sequential path %s", c.name, got, want)
			}

			// what is found
			for _, v := range c.probes {
				q := head + "$1" + tail
				var sp, sw int64
				errP := plain.QueryRowContext(ctx, q, v).Scan(&sp)
				errW := wire.QueryRowContext(ctx, q, v).Scan(&sw)
				p := rt.NewPipeline(ctx, wire, rt.NewStmtCache(rt.WithWire(rt.WireRequired)), nil, false, eng)
				args := rt.AcquireArgsCap(1)
				*args = append(*args, v)
				fut := rt.QueueSlice(p, count.StmtID, count, rt.RenderInput{}, rt.MakeVariantKey(count.StmtID, 0, 0, 0),
					nil, args, nil, func(r rt.RowScanner, n *int64) error { return r.Scan(n) })
				flushErr := p.Flush()
				got, ferr := fut.Get()
				var pipe int64
				if flushErr == nil && ferr == nil && len(got) == 1 {
					pipe = got[0]
				} else if flushErr == nil {
					flushErr = ferr
				}
				seq, viaWire, viaPipe := atOutcome(sp, errP), atOutcome(sw, errW), atOutcome(pipe, flushErr)
				if seq != viaWire || seq != viaPipe {
					t.Errorf("%s: probing with %T %v: pgx %s (%v), pgxwire %s (%v), pipeline %s (%v)", c.name, v, v,
						seq, errP, viaWire, errW, viaPipe, flushErr)
				}
			}
		}
	})
}

// A statement whose arguments need their parameter types, queued after a CREATE TABLE of its table in the same
// flush: the types are described before the batch runs, when the table does not exist yet, so the pipeline
// runs on the sequential path (a statement fallback), or fails saying why where the wire is required.
func TestRealEnginePGWireTypesAfterASchemaChangeInTheSameFlush(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL-protocol engines only")
		}
		ctx := ctxT(t)
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		wire := sql.OpenDB(pgxwire.Connector(cfg))
		t.Cleanup(func() { _ = wire.Close() })
		eng := rt.EnginePostgres
		if e.family == famCockroach {
			eng = rt.EngineCockroachDB
		}
		for _, mode := range []rt.WireMode{rt.WirePreferred, rt.WireRequired} {
			name := uniqueName("sg_atddl")
			t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + name) })
			create := rt.RegisterDescriptor(eng, &rt.QueryDescriptor{Name: "AtCreate",
				Segments: []string{"CREATE TABLE " + name + " (id int8, v real)"}})
			insert := rt.RegisterDescriptor(eng, &rt.QueryDescriptor{
				Name: "AtInsertAfterCreate", StmtVerb: rt.VerbInsert, Segments: []string{"INSERT INTO " + name +
					" (id, v) VALUES (", ", ", ")"},
				Slots: []rt.Slot{{Kind: rt.SlotScalar}, {Kind: rt.SlotScalar}},
			})
			cache := rt.NewStmtCache(rt.WithWire(mode))
			p := rt.NewPipeline(ctx, wire, cache, nil, false, eng)
			p.QueueExec(create.StmtID, create, rt.RenderInput{}, rt.MakeVariantKey(create.StmtID, 0, 0, 0), nil,
				rt.AcquireArgsCap(0), nil)
			args := rt.AcquireArgsCap(2)
			*args = append(*args, int64(1), atTies[0])
			p.QueueExec(insert.StmtID, insert, rt.RenderInput{}, rt.MakeVariantKey(insert.StmtID, 0, 0, 0), nil, args,
				nil)
			err := p.Flush()
			st := cache.Stats()
			if mode == rt.WireRequired {
				if err == nil || !strings.Contains(err.Error(), "AtCreate") || !strings.Contains(err.Error(),
					"flush the schema change first") {
					t.Errorf("wire required: %v, want an error naming the CREATE", err)
				}
				continue
			}
			var stored float64
			if err != nil || st.FallbackReasons[rt.FallbackStatement] != 1 || st.WireDescribes != 0 {
				t.Errorf("wire preferred: %v, %d statement fallbacks, %d describes", err,
					st.FallbackReasons[rt.FallbackStatement], st.WireDescribes)
			} else if err := db.QueryRowContext(ctx,
				"SELECT v::float8 FROM "+name).Scan(&stored); err != nil || stored != 1 {
				t.Errorf("wire preferred: stored %v (%v), want %v as the sequential path rounds %v", stored, err, 1,
					atTies[0])
			}
		}
	})
}

// A forwarded value needs its parameter types: queued after a statement that cannot change what a name
// resolves to or a column's type (SET, SET LOCAL, LOCK, TRUNCATE, NOTIFY, CREATE INDEX, ...), the pipeline
// keeps its single round trip; after one that can (a CREATE TEMP TABLE shadowing the table, a comment before it
// included; a SET LOCAL search_path however it is written; on CockroachDB any schema statement, before which it
// commits the transaction), it runs on the sequential path, or fails saying why where the wire is required.
// Either way the value stored is the sequential path's. A statement the engine refuses on the sequential path
// is skipped.
func TestRealEnginePGWireTypesAfterOtherStatementsInTheSameFlush(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL-protocol engines only")
		}
		ctx := ctxT(t)
		col := "real" // a forwarded value for a real on CockroachDB runs sequentially anyway (FallbackServer)
		if e.family == famCockroach {
			col = "float8"
		}
		for _, s := range []string{
			"CREATE TABLE sg_sc (id int8, v " + col + ")",
			"CREATE SCHEMA sg_other", // what a SET LOCAL search_path makes sg_sc resolve to
			"CREATE TABLE sg_other.sg_sc (id int8, v float8)",
			"CREATE TABLE sg_sc_src (k int8 PRIMARY KEY, d float8)",
			"INSERT INTO sg_sc_src VALUES (1, 0.1)",
		} {
			mustExec(t, db, s)
		}
		// the database is emptied by one DROP SCHEMA of every schema, which YugabyteDB does not support
		t.Cleanup(func() { _, _ = db.Exec("DROP SCHEMA sg_other CASCADE") })
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		wdb := sql.OpenDB(pgxwire.Connector(cfg))
		t.Cleanup(func() { _ = wdb.Close() })
		type pipe = typq.Pipeline
		// changes: may change the schema, there (always, or only on CockroachDB, which commits the transaction
		// before a schema statement): the pipeline runs on the sequential path
		const never, onCockroach, always = 0, 1, 2
		for _, lead := range []struct {
			name    string
			queue   func(pl *pipe)
			changes int
		}{
			{"nothing", func(pl *pipe) {}, never},
			{"SET", func(pl *pipe) { pl.ScSetTimeout() }, never},
			{"SET LOCAL", func(pl *pipe) { pl.ScSetLocal() }, never},
			{"set_config", func(pl *pipe) { pl.ScSetConfig("sg_sc") }, never},
			{"SET CONSTRAINTS", func(pl *pipe) { pl.ScSetConstraints() }, never},
			{"LOCK", func(pl *pipe) { pl.ScLock() }, onCockroach},
			{"TRUNCATE", func(pl *pipe) { pl.ScTruncate() }, onCockroach},
			{"NOTIFY", func(pl *pipe) { pl.ScNotify() }, onCockroach},
			{"ANALYZE", func(pl *pipe) { pl.ScAnalyze() }, onCockroach},
			{"COMMENT", func(pl *pipe) { pl.ScComment() }, onCockroach},
			{"CREATE INDEX", func(pl *pipe) { pl.ScCreateIndex() }, onCockroach},
			{"WITH ... INSERT", func(pl *pipe) { pl.ScInsCte(8, 0.5) }, never},
			{"Try", func(pl *pipe) { pl.Try(func(pl *pipe) { pl.ScIns(7, 0.5) }) }, never},
			{"SET LOCAL search_path", func(pl *pipe) { pl.ScSetLocalSearchPath() }, always},
			{`SET LOCAL U&"search\005fpath"`, func(pl *pipe) { pl.ScSetLocalEscaped() }, always},
			{`SET LOCAL <form feed> search_path`, func(pl *pipe) { pl.ScSetLocalFormFeed() }, always},
			{"CREATE TEMP TABLE", func(pl *pipe) { pl.ScCreate() }, always},
			{"a comment, CREATE TEMP TABLE", func(pl *pipe) { pl.ScCommentedCreate() }, always},
		} {
			changes := lead.changes == always || lead.changes == onCockroach && e.family == famCockroach
			stored := map[runtime.WireMode]float64{}
			for i, mode := range []runtime.WireMode{runtime.WireOff, runtime.WirePreferred, runtime.WireRequired} {
				id := int64(100 + i)
				q := typq.New(wdb, runtime.WithWire(mode))
				var got *runtime.RowFuture[float64]
				err := q.PipelineTx(ctx, nil, func(pl *typq.Pipeline) error {
					lead.queue(pl)
					pl.ScInsFwd(id, pl.ScSrc(1).Arg())
					got = pl.ScGet(id)
					return nil
				})
				if err == nil {
					stored[mode], err = got.Get()
				}
				if mode == runtime.WireOff {
					if err != nil {
						t.Logf("%s: refused by the engine, skipped: %v", lead.name, err)
						break
					}
					continue
				}
				st := q.CacheStats()
				fellBack := st.FallbackReasons[runtime.FallbackStatement]
				switch {
				case mode == runtime.WireRequired && changes:
					if err == nil || !strings.Contains(err.Error(), "flush the schema change first") {
						t.Errorf("%s, wire required: %v, want a schema change fallback error", lead.name, err)
					}
				case err != nil:
					t.Errorf("%s, mode %d: %v", lead.name, mode, err)
				case stored[mode] != stored[runtime.WireOff]:
					t.Errorf("%s, mode %d: stored %v, the sequential path %v", lead.name, mode, stored[mode],
						stored[runtime.WireOff])
				case changes && (fellBack != 1 || st.SequentialPipelines != 1):
					t.Errorf("%s: %d statement fallbacks, %d sequential pipelines, want 1", lead.name, fellBack,
						st.SequentialPipelines)
				case !changes && (fellBack != 0 || st.WirePipelines != 1):
					t.Errorf("%s, mode %d: %d statement fallbacks, %d single-round-trip pipelines, want 0 and 1",
						lead.name, mode, fellBack, st.WirePipelines)
				}
			}
		}
	})
}

// A statement that ends the transaction (COMMIT), or undoes what an earlier flush of it did (ROLLBACK TO
// SAVEPOINT of a CREATE TEMP TABLE that shadowed a table), changes what a later forwarded value's statement
// resolves to or the settings it travels in: the pipeline runs on the sequential path, and stores what the
// sequential path stores. A column altered by an earlier flush than the one a forwarded value is queued in
// (whose types are cached by then) is described again.
func TestRealEnginePGWireTypesAfterTransactionControl(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() || e.family == famCockroach {
			t.Skip("PostgreSQL and YugabyteDB: CockroachDB commits before its schema statements anyway")
		}
		ctx := ctxT(t)
		for _, s := range []string{
			"CREATE TABLE sg_sc (id int8, v float8)", // a temporary sg_sc (v real) shadows it
			"CREATE TABLE sg_sc_src (k int8 PRIMARY KEY, d float8)",
			"INSERT INTO sg_sc_src VALUES (1, 0.1)",
		} {
			mustExec(t, db, s)
		}
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		wdb := sql.OpenDB(pgxwire.Connector(cfg))
		wdb.SetMaxOpenConns(1) // a temporary table lives on one connection
		t.Cleanup(func() { _ = wdb.Close() })
		for _, tc := range []struct {
			name       string
			sequential uint64 // the pipelines that run on the sequential path (a statement fallback), wire preferred
			body       func(q *typq.Queries, id int64) (*runtime.RowFuture[float64], error)
		}{
			{"ROLLBACK TO SAVEPOINT", 1, func(q *typq.Queries, id int64) (fut *runtime.RowFuture[float64], err error) {
				err = q.InTx(ctx, nil, func(qt *typq.Queries) error {
					pl := qt.Pipeline(ctx)
					pl.ScSavepoint()
					pl.ScCreateTemp()
					if err := pl.Flush(); err != nil {
						return err
					}
					pl = qt.Pipeline(ctx)
					pl.ScRollbackTo()
					pl.ScInsFwd(id, pl.ScSrc(1).Arg())
					fut = pl.ScGet(id)
					return pl.Flush()
				})
				return fut, err
			}},
			{"COMMIT", 1, func(q *typq.Queries, id int64) (*runtime.RowFuture[float64], error) {
				pl := q.Pipeline(ctx)
				pl.ScCommit()
				pl.ScInsFwd(id, pl.ScSrc(1).Arg())
				fut := pl.ScGet(id)
				return fut, pl.Flush()
			}},
			{"ALTER TABLE in an earlier flush", 0, func(q *typq.Queries, id int64) (*runtime.RowFuture[float64],
				error) {
				for _, flush := range []func(pl *typq.Pipeline){
					func(pl *typq.Pipeline) { pl.ScAlterReal() },
					func(pl *typq.Pipeline) { pl.ScInsFwd(id+1000, pl.ScSrc(1).Arg()) }, // describes: real
					func(pl *typq.Pipeline) { pl.ScAlterDouble() },
				} {
					pl := q.Pipeline(ctx)
					flush(pl)
					if err := pl.Flush(); err != nil {
						return nil, err
					}
				}
				pl := q.Pipeline(ctx)
				pl.ScInsFwd(id, pl.ScSrc(1).Arg()) // must describe again: float8
				fut := pl.ScGet(id)
				return fut, pl.Flush()
			}},
		} {
			stored := map[runtime.WireMode]string{}
			for i, mode := range []runtime.WireMode{runtime.WireOff, runtime.WirePreferred} {
				q := typq.New(wdb, runtime.WithWire(mode))
				fut, err := tc.body(q, int64(100+i))
				v := 0.0
				if err == nil {
					v, err = fut.Get()
				}
				if err != nil {
					stored[mode] = "error: " + err.Error()
				} else {
					stored[mode] = strconv.FormatFloat(v, 'g', -1, 64)
				}
				if st := q.CacheStats(); mode == runtime.WirePreferred && (st.SequentialPipelines != tc.sequential ||
					st.FallbackReasons[runtime.FallbackStatement] != tc.sequential) {
					t.Errorf("%s: %d sequential pipelines, %d statement fallbacks, want %d", tc.name,
						st.SequentialPipelines,
						st.FallbackReasons[runtime.FallbackStatement], tc.sequential)
				}
			}
			if stored[runtime.WireOff] != stored[runtime.WirePreferred] {
				t.Errorf("%s: sequential %s, single round trip %s", tc.name, stored[runtime.WireOff],
					stored[runtime.WirePreferred])
			}
		}
	})
}

// atDescriptor registers a statement whose segments are head and tail around one scalar argument.
func atDescriptor(eng rt.Engine, name, head, tail string) *rt.QueryDescriptor {
	return rt.RegisterDescriptor(eng, &rt.QueryDescriptor{
		Name: "At" + name, StmtVerb: rt.VerbSelect, Segments: []string{head, tail},
		Slots: []rt.Slot{{Kind: rt.SlotScalar}},
	})
}

// atDump is the rows of table that have a value in col, the value in its text form.
func atDump(t *testing.T, db *sql.DB, table, col string) string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		"SELECT id, "+col+"::text FROM "+table+" WHERE "+col+" IS NOT NULL ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id int
		var v sql.NullString
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%d=%s;", id, v.String)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// TestRealEngineRealColumnFromGeneratedCode stores and finds float64 values in a REAL column through generated
// code of dialect postgres, on the sequential path and in pipelines of every shape (a multi-row INSERT of
// several row counts, gated or not, an IN list, an optional block, an If arm, a Try block, a forwarded value,
// concurrent pipelines). CockroachDB keeps a REAL as a float64 and rounds a value only where it arrives as a
// binary float4, as on the sequential path: the runtime must find out the server by itself and bind each
// value as the sequential path does, describing each statement shape once, and only where a value needs it.
func TestRealEngineRealColumnFromGeneratedCode(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL-protocol engines only")
		}
		ctx := ctxT(t)
		drop := []string{"DROP TABLE IF EXISTS sg_fr", "DROP TABLE IF EXISTS sg_fr_src"}
		for _, s := range append(drop, "CREATE TABLE sg_fr (id int8 PRIMARY KEY, v real)",
			"CREATE TABLE sg_fr_src (k int8 PRIMARY KEY, d float8)", "INSERT INTO sg_fr_src VALUES (1, 0.1)") {
			mustExec(t, db, s)
		}
		t.Cleanup(func() {
			for _, s := range drop {
				_, _ = db.Exec(s)
			}
		})
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		wdb := sql.OpenDB(pgxwire.Connector(cfg))
		t.Cleanup(func() { _ = wdb.Close() })
		crdb := e.family == famCockroach
		onCockroach := map[bool]uint64{true: 1, false: 0}[crdb]
		seq := typq.New(wdb, runtime.WithWire(runtime.WireOff))
		q := typq.New(wdb, runtime.WithWire(runtime.WireRequired))
		if _, err := seq.FrIns(ctx, []typq.FrRow{{ID: 1, V: 0.1}}); err != nil {
			t.Fatal(err)
		}
		same := func(what string, want int64, wantErr error, got *runtime.RowFuture[int64], flushErr error) {
			t.Helper()
			n, err := got.Get()
			if flushErr != nil {
				n, err = 0, flushErr
			}
			if want != n || (wantErr == nil) != (err == nil) {
				t.Errorf("%s: sequential %d (%v), pipeline %d (%v)", what, want, wantErr, n, err)
			}
		}
		describes := func(q *typq.Queries) uint64 { return q.CacheStats().WireDescribes }

		// a forwarded value cannot be rounded on CockroachDB: that pipeline runs sequentially
		{
			auto := typq.New(wdb)
			want, wantErr := seq.FrCountFwd(ctx, 0.1)
			pl := auto.Pipeline(ctx)
			g := pl.FrCountFwd(pl.FrSrc(1).Arg())
			same("forwarded", want, wantErr, g, pl.Flush())
			pl = auto.Pipeline(ctx)
			g = pl.FrCountFwd(runtime.Val(0.1))
			same("Val", want, wantErr, g, pl.Flush())
			st := auto.CacheStats()
			if fell := st.FallbackReasons[runtime.FallbackServer]; fell != onCockroach || st.WirePipelines != 2-fell {
				t.Errorf("forwarded: %d sequential (server), %d in one round trip", fell, st.WirePipelines)
			}
		}
		// an IN list, an optional block, an If arm and a Try block
		{
			want, wantErr := seq.FrCountIn(ctx, []float64{0.1, 0.2})
			pl := q.Pipeline(ctx)
			g := pl.FrCountIn([]float64{0.1, 0.2})
			same("IN list", want, wantErr, g, pl.Flush())

			want, wantErr = seq.FrCount(ctx, 0.1, typq.FrAbove(0.05))
			pl = q.Pipeline(ctx)
			g = pl.FrCount(0.1, typq.FrAbove(0.05))
			same("optional block", want, wantErr, g, pl.Flush())

			want, wantErr = seq.FrCount(ctx, 0.1)
			pl = q.Pipeline(ctx)
			c := pl.FrCountID(1)
			var gated, tried *runtime.RowFuture[int64]
			pl.If(c.Found(), func(pl *typq.Pipeline) { gated = pl.FrCount(0.1) })
			pl.Try(func(pl *typq.Pipeline) { tried = pl.FrCount(0.1) })
			flushErr := pl.Flush()
			same("If arm", want, wantErr, gated, flushErr)
			same("Try block", want, wantErr, tried, flushErr)
		}
		// concurrent pipelines, cold, of shared and distinct shapes
		{
			want, _ := seq.FrCount(ctx, 0.1)
			qc := typq.New(wdb, runtime.WithWire(runtime.WireRequired))
			var wg sync.WaitGroup
			errs := make(chan error, 16)
			for g := range 16 {
				wg.Go(func() {
					for n := range 4 {
						pl := qc.Pipeline(ctx)
						f := pl.FrCount(0.1)
						vs := make([]float64, 1+(g+n)%5)
						for i := range vs {
							vs[i] = 0.1
						}
						in := pl.FrCountIn(vs)
						if err := pl.Flush(); err != nil {
							errs <- err
							return
						}
						got, err := f.Get()
						gotIn, errIn := in.Get()
						if err != nil || errIn != nil || got != want || gotIn != want {
							errs <- fmt.Errorf("counts %d, %d (%v, %v), want %d", got, gotIn, err, errIn, want)
							return
						}
					}
				})
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error("concurrent:", err)
			}
		}
		// a multi-row INSERT: one describe for every row count (CockroachDB only), none warm
		{
			insert := func(base int64, n int) {
				t.Helper()
				rows := make([]typq.FrRow, n)
				for i := range rows {
					rows[i] = typq.FrRow{ID: base + int64(i), V: 0.1}
				}
				pl := q.Pipeline(ctx)
				pl.FrIns(rows)
				if err := pl.Flush(); err != nil {
					t.Fatalf("%d rows: %v", n, err)
				}
			}
			before := describes(q)
			for n := 1; n <= 6; n++ {
				insert(int64(1000+10*n), n)
			}
			cold := describes(q) - before
			for n := 1; n <= 6; n++ {
				insert(int64(2000+10*n), n)
			}
			if warm := describes(q) - before - cold; cold != onCockroach || warm != 0 {
				t.Errorf("multi-row INSERT of 1..6 rows: %d describes cold, %d warm", cold, warm)
			}
			var differ int64
			if err := db.QueryRowContext(ctx,
				"SELECT count(*) FROM sg_fr WHERE id >= 1000 AND v <> (SELECT v FROM sg_fr WHERE id = 1)").Scan(
				&differ); err != nil || differ != 0 {
				t.Errorf("multi-row INSERT: %d rows differ from the sequential one (%v)", differ, err)
			}
		}
		// a gated multi-row INSERT, cold: one describe in all
		{
			rows := func(base int64) []typq.FrRow {
				return []typq.FrRow{{ID: base, V: 0.1}, {ID: base + 1,
					V: 1.0 / 3}}
			}
			if _, err := seq.FrIns(ctx, rows(3000)); err != nil {
				t.Fatal(err)
			}
			fresh := typq.New(wdb, runtime.WithWire(runtime.WireRequired))
			pl := fresh.Pipeline(ctx)
			c := pl.FrCountID(1)
			pl.If(c.Found(), func(pl *typq.Pipeline) { pl.FrIns(rows(4000)) })
			if err := pl.Flush(); err != nil {
				t.Fatal(err)
			}
			if n := describes(fresh); n != 1 {
				t.Errorf("gated multi-row INSERT: %d describes, want 1", n)
			}
			var alike int64
			const alikeRows = "SELECT count(*) FROM sg_fr s JOIN sg_fr p ON p.id = s.id + 1000 " +
				"WHERE s.id IN (3000, 3001) AND s.v = p.v"
			if err := db.QueryRowContext(ctx, alikeRows).Scan(&alike); err != nil || alike != 2 {
				t.Errorf("gated multi-row INSERT: %d of 2 rows as the sequential path stores them (%v)", alike, err)
			}
		}
		// only what needs a description asks for one
		{
			before := describes(q)
			for range 3 {
				pl := q.Pipeline(ctx)
				pl.FrCountID(1)
				pl.FrCount(0.1)
				if err := pl.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			fresh := typq.New(wdb, runtime.WithWire(runtime.WireRequired))
			pl := fresh.Pipeline(ctx)
			pl.FrCountID(1)
			pl.FrCount(0.5)
			if err := pl.Flush(); err != nil {
				t.Fatal(err)
			}
			if warm, cold := describes(q)-before, describes(fresh); warm != 0 || cold != 0 {
				t.Errorf("%d describes warm, %d for values a text sends exactly", warm, cold)
			}
		}
		// floats halfway between two float32s: stored and found as the sequential path rounds them
		for i, tie := range atTies {
			id := int64(5000 + 10*i)
			if _, err := seq.FrIns(ctx, []typq.FrRow{{ID: id, V: tie}}); err != nil {
				t.Fatal(err)
			}
			pl := q.Pipeline(ctx)
			pl.FrIns([]typq.FrRow{{ID: id + 1, V: tie}})
			if err := pl.Flush(); err != nil {
				t.Fatal(err)
			}
			var alike bool
			if err := db.QueryRowContext(ctx, "SELECT s.v = p.v FROM sg_fr s, sg_fr p WHERE s.id = $1 AND p.id = $2",
				id, id+1).Scan(&alike); err != nil || !alike {
				t.Errorf("tie %v: the pipeline stored another value than the sequential path (%v)", tie, err)
			}
			want, wantErr := seq.FrCount(ctx, tie)
			pl = q.Pipeline(ctx)
			g := pl.FrCount(tie)
			same(fmt.Sprintf("tie %v", tie), want, wantErr, g, pl.Flush())
		}
	})
}
