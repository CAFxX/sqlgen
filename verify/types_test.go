package verify

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestParseGoType(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		in       string
		class    class
		bits     int
		unsigned bool
		nullOK   bool
		known    bool
	}{
		{"int64", clInt, 64, false, false, true},
		{"int", clInt, 64, false, false, true},
		{"uint", clInt, 64, true, false, true},
		{"uint32", clInt, 32, true, false, true},
		{"rune", clInt, 32, false, false, true},
		{"int16", clInt, 16, false, false, true},
		{"uint16", clInt, 16, true, false, true},
		{"byte", clInt, 8, true, false, true},
		{"int8", clInt, 8, false, false, true},
		{"*int64", clInt, 64, false, true, true},
		{"float32", clFloat, 32, false, false, true},
		{"*float64", clFloat, 64, false, true, true},
		{"string", clString, 0, false, false, true},
		{"[]byte", clBytes, 0, false, true, true},
		{"json.RawMessage", clJSON, 0, false, true, true},
		{"bool", clBool, 0, false, false, true},
		{"time.Time", clTime, 0, false, false, true},
		{"sql.NullString", clString, 0, false, true, true},
		{"sql.NullInt64", clInt, 64, false, true, true},
		{"sql.NullInt32", clInt, 32, false, true, true},
		{"sql.NullInt16", clInt, 16, false, true, true},
		{"sql.NullByte", clInt, 8, true, true, true},
		{"sql.NullFloat64", clFloat, 64, false, true, true},
		{"sql.NullBool", clBool, 0, false, true, true},
		{"sql.NullTime", clTime, 0, false, true, true},
		{"sql.Null[int32]", clInt, 32, false, true, true},
		{"any", clUnknown, 0, false, true, false},
		{"uuid.UUID", clUnknown, 0, false, false, false},
		{"*uuid.UUID", clUnknown, 0, false, true, false},
	} {
		g := parseGoType(c.in)
		if g.class != c.class || g.bits != c.bits || g.unsigned != c.unsigned || g.nullOK != c.nullOK || g.known != c.known || g.name != c.in {
			t.Errorf("parseGoType(%q) = %+v", c.in, g)
		}
	}
}

func TestServerTypes(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		got   sqlType
		class class
		bits  int
		scale int
	}{
		{pgType("int2", 'b', -1), clInt, 16, -1},
		{pgType("oid", 'b', -1), clInt, 32, -1},
		{pgType("numeric", 'b', 4+(10<<16)+2), clDecimal, 0, 2},
		{pgType("numeric", 'b', -1), clDecimal, 0, -1},
		{pgType("float4", 'b', -1), clFloat, 32, -1},
		{pgType("citext", 'b', -1), clString, 0, -1},
		{pgType("mood", 'e', -1), clString, 0, -1},
		{pgType("_int4", 'b', -1), clText, 0, -1},
		{pgType("interval", 'b', -1), clText, 0, -1},
		{pgType("geometry", 'b', -1), clUnknown, 0, -1},
		{mysqlType("UNSIGNED BIGINT", 0), clInt, 64, 0},
		{mysqlType("MEDIUMINT", -1), clInt, 24, -1},
		{mysqlType("YEAR", -1), clInt, 16, -1},
		{mysqlType("DECIMAL", 2), clDecimal, 0, 2},
		{mysqlType("ENUM", -1), clString, 0, -1},
		{mysqlType("BIT", -1), clBytes, 0, -1},
		{mysqlType("TIME", -1), clText, 0, -1},
		{mysqlType("JSON", -1), clJSON, 0, -1},
		{mysqlType("GEOMETRY", -1), clUnknown, 0, -1},
		{sqliteType(""), clUnknown, 0, -1},
		{sqliteType("timestamp"), clTime, 0, -1},
		{sqliteType("BOOLEAN"), clBool, 0, -1},
		{sqliteType("BIGINT"), clInt, 0, -1},
		{sqliteType("NVARCHAR(10)"), clString, 0, -1},
		{sqliteType("CLOB"), clString, 0, -1},
		{sqliteType("BLOB"), clBytes, 0, -1},
		{sqliteType("DOUBLE PRECISION"), clFloat, 64, -1},
		{sqliteType("DECIMAL(10,2)"), clDecimal, 0, -1},
	} {
		if c.got.class != c.class || c.got.bits != c.bits || c.got.scale != c.scale {
			t.Errorf("%q: %+v", c.got.name, c.got)
		}
	}
	if mysqlType("UNSIGNED INT", -1).unsigned != true || clText.String() != "text" || clUnknown.String() != "unknown" {
		t.Error("names")
	}
}

// The verdicts the engine tests cannot reach (types none of the engines' sample tables has).
func TestVerdicts(t *testing.T) {
	t.Parallel()
	i8 := sqlType{class: clInt, bits: 8}
	u64 := sqlType{class: clInt, bits: 64, unsigned: true}
	for _, c := range []struct {
		f    family
		s    sqlType
		g    string
		want severity
	}{
		{famMySQL, u64, "int64", sevWarning},
		{famMySQL, u64, "uint64", sevOK},
		{famMySQL, sqlType{class: clInt, bits: 32, unsigned: true}, "int64", sevOK},
		{famMySQL, i8, "bool", sevOK},
		{famMySQL, sqlType{class: clInt, bits: 64}, "bool", sevWarning},
		{famSQLite, sqlType{class: clInt}, "bool", sevWarning},
		{famPostgres, sqlType{class: clInt, bits: 64}, "bool", sevError},
		{famPostgres, sqlType{class: clBool}, "int64", sevError},
		{famPostgres, sqlType{class: clBool}, "float64", sevError},
		{famMySQL, sqlType{class: clBool}, "float64", sevOK},
		{famPostgres, sqlType{class: clDecimal, scale: 0}, "int64", sevOK},
		{famPostgres, sqlType{class: clUUID}, "json.RawMessage", sevWarning},
		{famMySQL, sqlType{class: clUUID}, "json.RawMessage", sevOK},
		{famSQLite, sqlType{class: clString}, "json.RawMessage", sevError},
		{famPostgres, sqlType{class: clTime}, "json.RawMessage", sevError},
		{famPostgres, sqlType{class: clJSON}, "string", sevOK},
		{famPostgres, sqlType{class: clTime}, "[]byte", sevWarning},
		{famPostgres, sqlType{class: clUnknown}, "int64", sevOK},
		{famPostgres, sqlType{class: clString}, "uuid.UUID", sevOK},
	} {
		if got, _ := resultVerdict(c.f, c.s, parseGoType(c.g)); got != c.want {
			t.Errorf("%v %+v into %s: %d, want %d", c.f, c.s, c.g, got, c.want)
		}
	}
	for _, c := range []struct {
		s    class
		g    string
		want severity
	}{
		{clInt, "float64", sevWarning},
		{clDecimal, "float64", sevOK},
		{clText, "string", sevOK},
		{clBool, "string", sevWarning},
		{clJSON, "[]byte", sevWarning},
		{clBytes, "[]byte", sevOK},
		{clJSON, "json.RawMessage", sevOK},
		{clUUID, "json.RawMessage", sevWarning},
		{clInt, "json.RawMessage", sevError},
		{clJSON, "bool", sevOK},
		{clString, "time.Time", sevOK},
		{clInt, "time.Time", sevError},
		{clUnknown, "int64", sevOK},
		{clString, "uuid.UUID", sevOK},
	} {
		if got, _ := paramVerdict(sqlType{class: c.s}, parseGoType(c.g)); got != c.want {
			t.Errorf("param %v from %s: %d, want %d", c.s, c.g, got, c.want)
		}
	}
}

func TestSampleValues(t *testing.T) {
	t.Parallel()
	for g, want := range map[string]any{"int64": 1, "float32": 1.5, "string": "x", "[]byte": []byte("{}"), "bool": true,
		"time.Time": time.Date(2000, 1, 2, 3, 4, 5, 0, time.UTC), "uuid.UUID": nil} {
		got := sampleValue(g)
		if b, ok := want.([]byte); ok {
			if string(got.([]byte)) != string(b) {
				t.Errorf("%s: %v", g, got)
			}
			continue
		}
		if got != want {
			t.Errorf("%s: %v", g, got)
		}
	}
}

func TestTableRefs(t *testing.T) {
	t.Parallel()
	aliases, tables := tableRefs("SELECT * FROM `sch`.`orders` AS o JOIN items i ON i.o = o.id LEFT JOIN \"x\" WHERE o.id IN (SELECT id FROM t2) " +
		"JOIN (SELECT 1) d ON TRUE CROSS JOIN dual")
	if len(tables) != 4 || aliases["o"] != "orders" || aliases["orders"] != "orders" || aliases["i"] != "items" || aliases["x"] != "x" ||
		aliases["t2"] != "t2" || aliases["where"] != "" {
		t.Errorf("%v %v", aliases, tables)
	}
}

// A database that cannot be reached, or a DSN that cannot be parsed, fails Check before any statement.
func TestOpenFailures(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, c := range []struct{ dialect, dsn string }{
		{"postgres", "postgres://u@127.0.0.1:1/db?connect_timeout=2"},
		{"postgres", "::not a dsn"},
		{"mysql", "not a dsn"},
		{"mariadb", "u@tcp(127.0.0.1:1)/db?timeout=2s"},
		{"sqlite", filepath.Join(t.TempDir(), "no", "such", "dir", "x.db")},
	} {
		if eng, err := open(ctx, c.dialect, c.dsn); err == nil {
			eng.close()
			t.Errorf("%s %s: opened", c.dialect, c.dsn)
		}
	}
}
