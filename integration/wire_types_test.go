package integration

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/integration/typq"
	"github.com/CAFxX/sqlgen/runtime"
)

// The type matrix: one column per server type. The domain is an int4 on CockroachDB (no domains there).
const tmColumns = "ts timestamp, tstz timestamptz, d date, u uuid, n numeric(10,2), i2 int2, i4 int4, i8 int8, f4 float4, " +
	"f8 float8, t text, vc varchar(10), c char(5), b bytea, j json, jb jsonb, bo bool, e sg_tm_mood, dm %s, ia int4[], " +
	"ta text[], iv interval"

const tmText = "ts::text, tstz::text, d::text, u::text, n::text, i2::text, i4::text, i8::text, f4::text, f8::text, t, " +
	"vc::text, c::text, b::text, j::text, jb::text, bo::text, e::text, dm::text, ia::text, ta::text, iv::text"

// tmValue is the source row, as Go values (the inserts) and as SQL literals (sg_tm_src, the forwarded
// values). ts is a wall clock that does not exist in America/New_York (the DST gap), which a placeholder
// typed as timestamptz instead of timestamp would shift.
var (
	tmValue = typq.TmRow{
		Ts: time.Date(2024, 3, 10, 2, 30, 0, 123456000, time.UTC), Tstz: time.Date(2024, 3, 10, 7, 30, 0, 0, time.UTC),
		D: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), U: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", N: "12.345",
		I2: -7, I4: 42, I8: 9000000000, F4: 1.25, F8: 0.1, T: `it's \ ü`, Vc: "abc", C: "ab", B: []byte{0, 1, 0xff},
		J: `{"b":2, "a":1}`, Jb: `{"b":2, "a":1}`, Bo: true, E: "happy", Dm: 5, Ia: "{1,2,3}", Ta: `{a,"b c"}`,
		Iv: "1 day 02:00:00",
	}
	tmLiterals = `'2024-03-10 02:30:00.123456', '2024-03-10 07:30:00+00', '2024-02-29', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', ` +
		`12.345, -7, 42, 9000000000, 1.25, 0.1, 'it''s \ ü', 'abc', 'ab', '\x0001ff', '{"b":2, "a":1}', '{"b":2, "a":1}', ` +
		`true, 'happy', 5, '{1,2,3}', '{a,"b c"}', '1 day 02:00:00'`
)

func tmRow(k string) typq.TmRow { r := tmValue; r.K = k; return r }

func tmParams(k string) typq.TmInsParams { return typq.TmInsParams(tmRow(k)) }

// tmQueue queues, with the keys prefixed by pre, every way of storing the source row: a one-row INSERT,
// a multi-row INSERT with and without a column list, and an INSERT of values forwarded from sg_tm_src;
// then it counts, with forwarded values in the WHERE clause, the rows stored so far. The real column gets
// its value forwarded only where fwdReal: on CockroachDB that pipeline would run sequentially
// (TestRealEngineRealColumnFromGeneratedCode).
func tmQueue(p *typq.Pipeline, pre string, fwdReal bool) *runtime.RowFuture[int64] {
	p.TmIns(tmParams(pre + "plain")).AssertRows(1)
	p.TmInsRows([]typq.TmRow{tmRow(pre + "rows1"), tmRow(pre + "rows2")}).AssertRows(2)
	p.TmInsRowsAll([]typq.TmRowAll{typq.TmRowAll(tmRow(pre + "all1")), typq.TmRowAll(tmRow(pre + "all2"))}).AssertRows(2)
	u, ts := p.TmSrcU().AssertFound(), p.TmSrcTS().AssertFound()
	f4 := runtime.Val(tmValue.F4)
	if fwdReal {
		f4 = p.TmSrcF4().Arg()
	}
	p.TmInsFwd(typq.TmInsFwdPipelineParams{
		K: pre + "fwd", Ts: ts.Arg(), Tstz: p.TmSrcTSTZ().Arg(), D: p.TmSrcD().Arg(), U: u.Arg(), N: p.TmSrcN().Arg(),
		I2: p.TmSrcI2().Arg(), I4: p.TmSrcI4().Arg(), I8: p.TmSrcI8().Arg(), F4: f4, F8: p.TmSrcF8().Arg(),
		T: p.TmSrcT().Arg(), Vc: p.TmSrcVC().Arg(), C: p.TmSrcC().Arg(), B: p.TmSrcB().Arg(), J: p.TmSrcJ().Arg(),
		Jb: p.TmSrcJB().Arg(), Bo: p.TmSrcBO().Arg(), E: p.TmSrcE().Arg(), Dm: p.TmSrcDM().Arg(), Ia: p.TmSrcIA().Arg(),
		Ta: p.TmSrcTA().Arg(), Iv: p.TmSrcIV().Arg(),
	}).AssertRows(1)
	return p.TmCountFwd(u.Arg(), ts.Arg(), "%")
}

// tmPipeline stores the source row in every way outside an If, inside its taken arm and inside its arm
// that is not taken, in one PipelineTx; it reports the two counts.
func tmPipeline(ctx context.Context, q *typq.Queries, fwdReal bool) (string, error) {
	var outside, inside *runtime.RowFuture[int64]
	err := q.PipelineTx(ctx, nil, func(p *typq.Pipeline) error {
		outside = tmQueue(p, "", fwdReal)
		p.If(outside.Found(), func(p *typq.Pipeline) {
			inside = tmQueue(p, "if-", fwdReal)
		}).Else(func(p *typq.Pipeline) {
			tmQueue(p, "never-", fwdReal)
		})
		return nil
	})
	if err != nil {
		return "", err
	}
	a, err := outside.Get()
	if err != nil {
		return "", err
	}
	b, err := inside.Get()
	return fmt.Sprintf("counted %d, %d", a, b), err
}

// TestRealEngineServerTypedParams is the type matrix of the PostgreSQL-protocol engines: every column
// type, stored by a one-row INSERT, a multi-row INSERT with and without a column list and forwarded values
// (in VALUES and in a WHERE clause), outside and inside an If, on the sequential and on the single-round-trip
// path, in the default session and under a non-UTC TimeZone. No cast is written in the SQL. Every stored row
// must equal the source row, as read back through a separate connection, and both paths must store the
// same rows. The single-round-trip path costs 3 turns first-seen (the describe of the statements whose
// parameter types it needs, the names of the user-defined types, the batch) and 1 warm.
func TestRealEngineServerTypedParams(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("the $N dialect's type matrix")
		}
		ctx := ctxT(t)
		tmSetup(t, e, db)
		src := tmRows(t, db, "sg_tm_src")["src"]

		dsn := e.dsn
		for _, variant := range []string{"", "timezone=America/New_York"} {
			vdsn := dsn
			if variant != "" {
				sep := "?"
				if strings.Contains(dsn, "?") {
					sep = "&"
				}
				vdsn += sep + variant
			}
			var stored [2]string
			for path, wire := range []bool{false, true} {
				qdb, turns, _ := countingDB(t, vdsn, wire)
				q := typq.New(qdb)
				var got [2]int64
				for run := range got {
					mustExec(t, db, "DELETE FROM sg_tm")
					var counts string
					var err error
					got[run] = measure(t, qdb, turns, func() {
						counts, err = tmPipeline(ctx, q, e.family != famCockroach)
					})
					if err != nil {
						t.Fatalf("%q wire=%v: %v", variant, wire, err)
					}
					rows := tmRows(t, db, "sg_tm")
					keys := slices.Sorted(maps.Keys(rows))
					var sb strings.Builder
					fmt.Fprintln(&sb, counts)
					for _, k := range keys {
						fmt.Fprintf(&sb, "%s: %s\n", k, rows[k])
					}
					for _, k := range []string{"all1", "all2", "fwd", "plain", "rows1", "rows2"} {
						for _, pre := range []string{"", "if-"} {
							if rows[pre+k] != src {
								t.Errorf("%q wire=%v: row %s%s\n got %s\nwant %s", variant, wire, pre, k, rows[pre+k], src)
							}
							delete(rows, pre+k)
						}
					}
					for k := range rows {
						t.Errorf("%q wire=%v: unexpected row %s (an arm that is not taken)", variant, wire, k)
					}
					if counts != "counted 6, 12" {
						t.Errorf("%q wire=%v: %s, want 6, 12", variant, wire, counts)
					}
					stored[path] = sb.String()
				}
				st := q.CacheStats()
				_ = q.Close()
				if !wire {
					continue
				}
				t.Logf("TURNS %-10s %-26q wire first-seen=%d warm=%d", e.name, variant, got[0], got[1])
				if got != [2]int64{3, 1} || st.WireDescribes != 1 || st.WirePipelines != 2 || st.SequentialPipelines != 0 {
					t.Errorf("%q: turns first-seen/warm %v, want [3 1]; WireDescribes %d (want 1), WirePipelines %d, SequentialPipelines %d",
						variant, got, st.WireDescribes, st.WirePipelines, st.SequentialPipelines)
				}
			}
			if stored[0] != stored[1] {
				t.Errorf("%q: the paths disagree:\n%s\n%s", variant, stored[0], stored[1])
			}
		}
	})
}

// tmSetup creates the matrix's tables (sg_tm, and sg_tm_src with the source row) and types, dropped at the
// end of the test.
func tmSetup(t *testing.T, e engine, db *sql.DB) {
	t.Helper()
	drop := []string{"DROP TABLE IF EXISTS sg_tm", "DROP TABLE IF EXISTS sg_tm_src", "DROP TYPE IF EXISTS sg_tm_mood"}
	if e.family != famCockroach {
		drop = append(drop, "DROP DOMAIN IF EXISTS sg_tm_pos")
	}
	for _, s := range drop {
		mustExec(t, db, s)
	}
	t.Cleanup(func() {
		for _, s := range drop {
			_, _ = db.Exec(s)
		}
	})
	dom := "int4"
	if e.family != famCockroach {
		mustExec(t, db, "CREATE DOMAIN sg_tm_pos AS int4 CHECK (VALUE > 0)")
		dom = "sg_tm_pos"
	}
	mustExec(t, db, "CREATE TYPE sg_tm_mood AS ENUM ('sad', 'happy')")
	for _, tbl := range []string{"sg_tm", "sg_tm_src"} {
		mustExec(t, db, "CREATE TABLE "+tbl+" (k text PRIMARY KEY, "+fmt.Sprintf(tmColumns, dom)+")")
	}
	mustExec(t, db, "INSERT INTO sg_tm_src VALUES ('src', "+tmLiterals+")")
}

// tmRows reads table as text, by key.
func tmRows(t *testing.T, db *sql.DB, table string) map[string]string {
	t.Helper()
	rows, err := db.Query("SELECT k, concat_ws('|', " + tmText + ") FROM " + table)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			t.Fatal(err)
		}
		out[k] = v
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// An INSERT whose gated form could not mean the plain statement, queued inside an If arm, sends the pipeline
// down the sequential path on the single-round-trip drivers: an INSERT ... SELECT (no value list to gate:
// it used to run whatever the branch) and a DEFAULT value (an INSERT ... SELECT has none). Both arms: the
// taken one inserts, the other does not, on both paths; outside an If the statements keep the single round
// trip.
func TestRealEngineGatedInsertWithoutAValueListRunsSequentially(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("the type matrix's tables are PostgreSQL-protocol ones")
		}
		ctx := ctxT(t)
		tmSetup(t, e, db)
		for _, wire := range []bool{false, true} {
			mustExec(t, db, "DELETE FROM sg_tm")
			q := typq.New(openWire(t, e.dsn, wire))
			err := q.PipelineTx(ctx, nil, func(p *typq.Pipeline) error {
				src := p.TmSrcI8()
				p.If(src.Found(), func(p *typq.Pipeline) {
					p.TmInsSelect("sel-taken").AssertRows(1)
					p.TmInsDefault("def-taken").AssertRows(1)
				}).Else(func(p *typq.Pipeline) {
					p.TmInsSelect("sel-never")
					p.TmInsDefault("def-never")
				})
				return nil
			})
			if err != nil {
				t.Fatalf("wire=%v: %v", wire, err)
			}
			if st := q.CacheStats(); st.WirePipelines != 0 || st.SequentialPipelines != 1 {
				t.Errorf("wire=%v: %+v, want the sequential path", wire, st)
			}
			if got := strings.Join(slices.Sorted(maps.Keys(tmRows(t, db, "sg_tm"))), ","); got != "def-taken,sel-taken" {
				t.Errorf("wire=%v: stored %s", wire, got)
			}
			// ungated, the single round trip
			mustExec(t, db, "DELETE FROM sg_tm")
			if err := q.PipelineTx(ctx, nil, func(p *typq.Pipeline) error {
				p.TmInsSelect("sel").AssertRows(1)
				p.TmInsDefault("def").AssertRows(1)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if st := q.CacheStats(); wire && st.WirePipelines != 1 {
				t.Errorf("ungated: %+v, want the single round trip", st)
			}
			_ = q.Close()
		}
	})
}
