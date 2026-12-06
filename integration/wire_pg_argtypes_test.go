package integration

// A Go argument must mean the same thing on the single-round-trip path as on the sequential one, whatever
// type the server gives its placeholder. The sequential path describes the statement first and encodes each
// argument for the type the server reports (pgx, binary); the pipeline sends the arguments in text, without
// declared types, and the server parses them as the type it infers. Where the two disagree a row that is
// there is not found (or a different one is stored), so each column type is checked with values whose
// meaning depends on the type: a float64 that is not a float32 against a real column, a float32 against
// double precision and numeric, an int64 against int2, a time with an offset against timestamp, ... (What the
// sequential path refuses before sending anything, an int64 beyond an int2, and a []byte for a jsonb column,
// which the pipeline refuses with an explanation, are not meanings to compare.)

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// atCase is a column type with the Go values stored in it (one row each) and the Go values it is probed with.
type atCase struct {
	name, col string
	rows      []any
	probes    []any
}

var (
	atNY    = time.FixedZone("EST", -5*3600)
	atWall  = time.Date(2024, 3, 1, 22, 30, 0, 123456000, time.UTC)
	atCases = []atCase{
		{"real", "real", []any{0.1, float32(0.1), 1.0 / 3, 16777217.0}, []any{0.1, float32(0.1), 1.0 / 3, float32(1.0 / 3), 16777217.0, int64(1), 2.5}},
		{"double", "double precision", []any{0.1, float32(0.1), 1.0 / 3}, []any{0.1, float32(0.1), 1.0 / 3, float32(1.0 / 3), int64(1)}},
		{"numeric", "numeric(30,20)", []any{0.1, float32(0.1), "12.345", int64(7)}, []any{0.1, float32(0.1), "12.345", int64(7), 7.0}},
		{"int2", "int2", []any{int64(-7), int16(300)}, []any{int64(-7), int32(-7), int16(-7), int16(300), 300.0}},
		{"int4", "int4", []any{int64(-7), int32(70000)}, []any{int64(-7), int32(70000), int16(-7), int64(70000), 70000.0}},
		{"int8", "int8", []any{int64(-7), int64(1 << 40)}, []any{int64(-7), int32(-7), int64(1 << 40), 1099511627776.0}},
		{"date", "date", []any{atWall, time.Date(2024, 3, 1, 23, 30, 0, 0, atNY)}, []any{atWall, time.Date(2024, 3, 1, 23, 30, 0, 0, atNY), "2024-03-01"}},
		{"timestamp", "timestamp", []any{atWall, time.Date(2024, 3, 1, 22, 30, 0, 0, atNY)}, []any{atWall, time.Date(2024, 3, 1, 22, 30, 0, 0, atNY), "2024-03-01 22:30:00.123456"}},
		{"timestamptz", "timestamptz", []any{atWall, time.Date(2024, 3, 1, 22, 30, 0, 0, atNY)}, []any{atWall, time.Date(2024, 3, 1, 22, 30, 0, 0, atNY), time.Date(2024, 3, 2, 3, 30, 0, 0, time.UTC)}},
		{"uuid", "uuid", []any{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"}, []any{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", [16]byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}}},
		{"bytea", "bytea", []any{[]byte{0, 1, 0xff}, []byte("a'b\\c")}, []any{[]byte{0, 1, 0xff}, []byte("a'b\\c"), "a'b\\c"}},
		{"jsonb", "jsonb", []any{`{"b": 2, "a": 1}`, map[string]any{"a": 1}}, []any{`{"a": 1, "b": 2}`, `{"a":1}`, map[string]any{"a": 1}}},
		{"text", "text", []any{`it's \ ü`, ""}, []any{`it's \ ü`, "", []byte("")}},
		{"bool", "bool", []any{true}, []any{true, false}},
	}
)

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
			count := atDescriptor(eng, c.name+"Count", "SELECT count(*) FROM "+table+" WHERE "+col+" = ", "")
			insert := rt.RegisterDescriptor(eng, &rt.QueryDescriptor{
				Name: "AtInsert" + c.name, StmtVerb: rt.VerbInsert, Segments: []string{"INSERT INTO " + twin + " (id, " + col + ") VALUES (", ", ", ")"},
				Slots: []rt.Slot{{Kind: rt.SlotScalar}, {Kind: rt.SlotScalar}},
			})
			for i, v := range c.rows {
				if _, err := plain.ExecContext(ctx, "INSERT INTO "+table+" (id, "+col+") VALUES ($1, $2)", ci*100+i, v); err != nil {
					t.Fatalf("%s: storing %#v: %v", c.name, v, err)
				}
			}

			// what is stored: the same rows, whichever way they were written
			for i, v := range c.rows {
				p := rt.NewPipeline(ctx, wire, rt.NewStmtCache(rt.WithWire(rt.WireRequired)), nil, false, eng)
				args := rt.AcquireArgsCap(2)
				*args = append(*args, ci*100+i, v)
				p.QueueExec(insert.StmtID, insert, rt.RenderInput{}, rt.MakeVariantKey(insert.StmtID, 0, 0, 0), nil, args, nil)
				if err := p.Flush(); err != nil {
					t.Fatalf("%s: storing %#v in a pipeline: %v", c.name, v, err)
				}
			}
			if got, want := atDump(t, plain, twin, col), atDump(t, plain, table, col); got != want {
				t.Errorf("%s: a pipeline stored %s, the sequential path %s", c.name, got, want)
			}

			// what is found
			for _, v := range c.probes {
				q := "SELECT count(*) FROM " + table + " WHERE " + col + " = $1"
				var sp, sw int64
				errP := plain.QueryRowContext(ctx, q, v).Scan(&sp)
				errW := wire.QueryRowContext(ctx, q, v).Scan(&sw)
				p := rt.NewPipeline(ctx, wire, rt.NewStmtCache(rt.WithWire(rt.WireRequired)), nil, false, eng)
				args := rt.AcquireArgsCap(1)
				*args = append(*args, v)
				fut := rt.QueueSlice(p, count.StmtID, count, rt.RenderInput{}, rt.MakeVariantKey(count.StmtID, 0, 0, 0), nil, args, nil, func(r rt.RowScanner, n *int64) error { return r.Scan(n) })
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
					t.Errorf("%s: probing with %T %v: pgx %s (%v), pgxwire %s (%v), pipeline %s (%v)", c.name, v, v, seq, errP, viaWire, errW, viaPipe, flushErr)
				}
			}
		}
	})
}

// atDescriptor registers a statement whose segments are head and tail around one scalar argument.
func atDescriptor(eng rt.Engine, name, head, tail string) *rt.QueryDescriptor {
	return rt.RegisterDescriptor(eng, &rt.QueryDescriptor{
		Name: "At" + name, StmtVerb: rt.VerbSelect, Segments: []string{head, tail}, Slots: []rt.Slot{{Kind: rt.SlotScalar}},
	})
}

// atDump is the rows of table that have a value in col, the value in its text form.
func atDump(t *testing.T, db *sql.DB, table, col string) string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), "SELECT id, "+col+"::text FROM "+table+" WHERE "+col+" IS NOT NULL ORDER BY id")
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
