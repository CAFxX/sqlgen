package pgxwire_test

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// Types of the application's own, which pgx binds through their underlying type or their Value method.
type (
	argBlob   []byte
	argStatus string
	argLevel  int64
	argRatio  float64
	argFlag   bool
	argTags   []string
	argMoney  int64 // a Value pgx does not call: it binds the underlying int64
	argDoc    struct{ A int }
	argID     [16]byte // a UUID type with a Value method, as github.com/google/uuid's
)

func (s argStatus) String() string { return "status " + string(s) }

func (m argMoney) Value() (driver.Value, error) { return fmt.Sprintf("%d.00", m), nil }

func (d argDoc) Value() (driver.Value, error) {
	b, err := json.Marshal(d)
	return string(b), err
}

func (u argID) Value() (driver.Value, error) {
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16]), nil
}

// An argument of a sequential call stores what pgx's stdlib driver stores for it, byte for byte (the column read
// back as text), or both refuse it: the types the in-band path takes (pgxwire.InBandArg) because their text is
// proven here, and the others because pgx runs them. The differences DOCS.md lists (Known divergences, row 6: a
// number, a time or a list bound to a text column) are left out. Each column takes its values one after the other
// through one statement, which runs unnamed and then prepared.
func TestSequentialArgumentsStoreWhatPgxStores(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, shared, plain *sql.DB) {
		ctx := ctxT(t)
		db, _ := onePool(t, e, 0)
		ns := func(y int, nsec int, loc *time.Location) time.Time { return time.Date(y, 3, 1, 22, 30, 5, nsec, loc) }
		ny := time.FixedZone("NY", -5*3600)
		x, s, money := int64(7), "s", argMoney(6)
		uuid := [16]byte{0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38, 0x0a, 0x11}
		type value struct {
			v      any
			inBand bool // the in-band path takes it
		}
		cases := []struct {
			col  string
			vals []value
		}{
			{"text", []value{{"x", true}, {argStatus("a"), true}, {&s, true}, {(*string)(nil), true},
				{sql.NullString{String: "n", Valid: true}, true}, {sql.NullString{}, true}, {argBlob("ab"), false},
				{netip.MustParseAddr("10.0.0.1"), false}, {90 * time.Minute, false},
				{json.RawMessage(`{"a":1}`), false},
				{argDoc{A: 1}, false}}},
			{"bytea", []value{{argBlob("ab"), false}, {[]byte{0, 1, 0xff}, false}}},
			{"jsonb", []value{{`{"b": 2}`, true}, {argBlob(`{"a":1}`), false}, {json.RawMessage(`{"a": 1}`), false},
				{map[string]any{"a": 1}, false}, {argDoc{A: 2}, false}}},
			{"int8", []value{{x, true}, {&x, true}, {(*int64)(nil), true}, {"12", true}, {int32(-3), true},
				{sql.NullInt64{Int64: 4, Valid: true}, true}, {sql.Null[int64]{V: 5, Valid: true}, true},
				{argLevel(8), false}, {argMoney(9), false}, {&money, false},
				{time.Duration(1500), false}}},
			{"float8", []value{{0.1, true}, {argRatio(0.1), false},
				{sql.NullFloat64{Float64: 0.5, Valid: true}, true}}},
			{"bool", []value{{true, true}, {argFlag(true), false}, {"t", true}}},
			{"numeric", []value{{"1.5", true}, {x, true}, {argMoney(3), false}}},
			{"timestamp", []value{{ns(2024, 1500, time.UTC), true}, {ns(2024, 999, time.UTC), true},
				{ns(2024, 999_999_999, ny), true}, {ns(1960, 1500, time.UTC), true}, {ns(0, 1500, time.UTC), true},
				{sql.NullTime{Time: ns(2024, 1500, ny), Valid: true}, true}}},
			{"timestamptz", []value{{ns(2024, 1500, time.UTC), true}, {ns(2024, 999, ny), true},
				{ns(1960, 999_999_999, time.UTC), true}, {ns(-50, 1500, ny), true},
				{sql.NullTime{Time: ns(2024, 1500, time.UTC), Valid: true}, true}}},
			{"date", []value{{ns(2024, 999_999_999, time.UTC), true},
				{time.Date(2024, 3, 1, 23, 59, 59, 999_999_999, ny), true}}},
			{"interval", []value{{90 * time.Minute, false}, {"01:30:00", true}}},
			{"inet", []value{{netip.MustParseAddr("10.0.0.1"), false}, {netip.MustParsePrefix("10.0.0.0/8"), false},
				{"10.0.0.2", true}}},
			{"uuid", []value{{uuid, true}, {argID(uuid), false}, {"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", true}}},
			{"int8[]", []value{{[]int64{1, 2}, true}, {[]*int64{&x, nil}, true}, {[2]int64{3, 4}, false},
				{[]sql.NullInt64{{Int64: 1, Valid: true}, {}}, true}, {argTags{"1"}, false}}},
			{"text[]", []value{{[]string{"a", "b,c", "NULL"}, true}, {[]argStatus{"a"}, false}, {argTags{"t"}, false}}},
			{"timestamptz[]", []value{{[]time.Time{ns(2024, 1500, time.UTC), ns(2024, 999, ny)}, true}}},
		}
		if e.crdb {
			cases = cases[:len(cases)-1] // CockroachDB stores timestamptz[] elements in its session's zone either way
		}
		var cols []string
		for i, c := range cases {
			cols = append(cols, fmt.Sprintf("c%d %s", i, c.col))
		}
		ddl := "CREATE TABLE %s (id int primary key, " + strings.Join(cols, ", ") + ")"
		viaPgx, viaWire := newTable(t, shared, ddl), newTable(t, shared, ddl)
		cache := genrt.NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		id := 0
		for i, c := range cases {
			col := fmt.Sprintf("c%d", i)
			insert := genrt.RegisterDescriptor(genrt.EnginePostgres, &genrt.QueryDescriptor{
				Name: "ArgsStore" + col, StmtVerb: genrt.VerbInsert,
				Segments: []string{"INSERT INTO " + viaWire + " (id, " + col + ") VALUES (", ", ", ")"},
				Slots:    []genrt.Slot{{Kind: genrt.SlotScalar}, {Kind: genrt.SlotScalar}},
			})
			for _, v := range c.vals {
				id++
				if got := pgxwire.InBandArg(v.v); got != v.inBand {
					t.Errorf("%s %T: in-band %v, want %v", c.col, v.v, got, v.inBand)
				}
				_, errP := plain.ExecContext(ctx, "INSERT INTO "+viaPgx+" (id, "+col+") VALUES ($1, $2)", id, v.v)
				in := genrt.RenderInput{}
				_, errW := cache.Exec(ctx, db, nil, true, genrt.MakeVariantKey(insert.StmtID, 0, 0, 0), insert.StmtID,
					genrt.ComputeBatchShapeTag(0, 0), 0, nil, genrt.DialectDollar, insert, &in, id, v.v)
				if (errP == nil) != (errW == nil) {
					t.Errorf("%s %T %v: pgx %v, sequential call %v", c.col, v.v, v.v, errP, errW)
				}
			}
			dump := func(table string) map[int]string {
				out := map[int]string{}
				rows, err := shared.QueryContext(ctx, "SELECT id, "+col+"::text FROM "+table+" ORDER BY id")
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				for rows.Next() {
					var n int
					var v sql.NullString
					if err := rows.Scan(&n, &v); err != nil {
						t.Fatal(err)
					}
					out[n] = fmt.Sprintf("%q:%v", v.String, v.Valid)
				}
				return out
			}
			p, w := dump(viaPgx), dump(viaWire)
			for k := 1; k <= id; k++ {
				if p[k] != w[k] {
					t.Errorf("%s, row %d: pgx stored %s, a sequential call %s", c.col, k, p[k], w[k])
				}
			}
		}
	})
}
