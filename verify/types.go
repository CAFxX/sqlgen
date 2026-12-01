package verify

import (
	"strconv"
	"strings"
)

// class is what a value is, on the server (a column or parameter type) and in Go (a declared type). The
// compatibility tables below are written in classes; each engine maps its type names to them.
type class uint8

const (
	clUnknown class = iota // a type the tables do not cover: never a finding
	clInt
	clFloat
	clDecimal
	clString
	clBytes
	clBool
	clTime // a point in time or a date
	clJSON
	clUUID
	clText // a server type that only a string (or []byte) can hold: time of day, interval, inet, arrays, ...
)

var classNames = [...]string{"unknown", "integer", "floating-point", "decimal", "text", "binary", "boolean", "time", "JSON", "UUID", "text"}

func (c class) String() string { return classNames[c] }

// family selects the engine-specific rows of the tables.
type family uint8

const (
	famPostgres family = iota // PostgreSQL, CockroachDB, YugabyteDB through pgx
	famMySQL                  // MySQL, MariaDB, TiDB through go-sql-driver/mysql
	famSQLite                 // modernc.org/sqlite
)

// sqlType is a server column or parameter type.
type sqlType struct {
	name     string // as the engine spells it, for messages
	class    class
	bits     int  // integer and float width, 0 when unknown
	unsigned bool // an UNSIGNED MySQL integer
	scale    int  // decimal scale, -1 when unknown
}

// goType is a declared Go type.
type goType struct {
	name     string
	class    class
	bits     int
	unsigned bool
	// nullOK: a NULL scans into it (a pointer, sql.Null*, []byte, json.RawMessage, any).
	nullOK bool
	// known: the tables cover it; a named type of the user's (uuid.UUID, a Scanner) is not checked.
	known bool
}

// parseGoType classifies a declared Go type (as written in the configuration).
func parseGoType(t string) goType {
	g := goType{name: t}
	t = strings.TrimSpace(t)
	if strings.HasPrefix(t, "*") {
		g = parseGoType(t[1:])
		g.name, g.nullOK = "*"+g.name, true
		return g
	}
	if strings.HasPrefix(t, "sql.Null[") && strings.HasSuffix(t, "]") {
		g = parseGoType(t[len("sql.Null[") : len(t)-1])
		g.name, g.nullOK = t, true
		return g
	}
	switch t {
	case "int", "int64", "uint", "uint64":
		g.class, g.bits = clInt, 64
	case "int32", "rune", "uint32":
		g.class, g.bits = clInt, 32
	case "int16", "uint16":
		g.class, g.bits = clInt, 16
	case "int8", "uint8", "byte":
		g.class, g.bits = clInt, 8
	case "float64":
		g.class, g.bits = clFloat, 64
	case "float32":
		g.class, g.bits = clFloat, 32
	case "string":
		g.class = clString
	case "[]byte", "[]uint8":
		g.class, g.nullOK = clBytes, true
	case "json.RawMessage":
		g.class, g.nullOK = clJSON, true
	case "bool":
		g.class = clBool
	case "time.Time":
		g.class = clTime
	case "sql.NullString":
		g.class, g.nullOK = clString, true
	case "sql.NullInt64":
		g.class, g.bits, g.nullOK = clInt, 64, true
	case "sql.NullInt32":
		g.class, g.bits, g.nullOK = clInt, 32, true
	case "sql.NullInt16":
		g.class, g.bits, g.nullOK = clInt, 16, true
	case "sql.NullByte":
		g.class, g.bits, g.unsigned, g.nullOK = clInt, 8, true, true
	case "sql.NullFloat64":
		g.class, g.bits, g.nullOK = clFloat, 64, true
	case "sql.NullBool":
		g.class, g.nullOK = clBool, true
	case "sql.NullTime":
		g.class, g.nullOK = clTime, true
	case "any", "interface{}":
		g.nullOK = true
		return g
	default:
		return g // a type of its own: not checked
	}
	g.known = true
	g.unsigned = g.unsigned || strings.HasPrefix(t, "uint") || t == "byte" || t == "sql.NullByte"
	return g
}

// severity of a finding.
type severity uint8

const (
	sevOK severity = iota
	sevWarning
	sevError
)

// resultVerdict judges scanning a column of type s into a declared Go type g (through database/sql and
// the engine's driver): sevError when typical values of s do not scan into g, sevWarning when they scan but
// some values fail or lose information, sevOK otherwise. The verdicts follow what the drivers do (they are
// checked against the engines by TestEngineTypeTablesMatchTheDrivers).
func resultVerdict(f family, s sqlType, g goType) (severity, string) {
	if !g.known || s.class == clUnknown {
		return sevOK, ""
	}
	switch g.class {
	case clInt:
		switch s.class {
		case clInt:
			switch {
			case s.unsigned && !g.unsigned && s.bits >= g.bits:
				return sevWarning, "an unsigned " + strconv.Itoa(s.bits) + "-bit column may overflow " + g.name
			case !s.unsigned && g.unsigned:
				return sevWarning, "negative values do not scan into " + g.name
			case s.bits > g.bits:
				return sevWarning, "a " + strconv.Itoa(s.bits) + "-bit column may overflow " + g.name
			}
			return sevOK, ""
		case clBool:
			if f == famPostgres {
				return sevError, ""
			}
			return sevOK, ""
		case clDecimal:
			if s.scale == 0 {
				return sevOK, ""
			}
			return sevWarning, "values with a fractional part do not scan into " + g.name
		case clFloat:
			return sevWarning, "values with a fractional part do not scan into " + g.name
		}
		return sevError, ""
	case clFloat:
		switch s.class {
		case clInt:
			return sevOK, ""
		case clBool:
			if f == famPostgres {
				return sevError, ""
			}
			return sevOK, "" // MySQL and SQLite booleans are integers
		case clFloat:
			if s.bits > g.bits {
				return sevWarning, "a " + strconv.Itoa(s.bits) + "-bit float loses precision in " + g.name
			}
			return sevOK, ""
		case clDecimal:
			return sevWarning, "a decimal loses precision in " + g.name
		}
		return sevError, ""
	case clString:
		switch s.class {
		case clInt, clFloat, clBool, clTime:
			return sevWarning, "the value scans as its text form"
		}
		return sevOK, ""
	case clBytes:
		switch s.class {
		case clInt, clFloat, clBool, clTime:
			return sevWarning, "the value scans as its text form"
		}
		return sevOK, ""
	case clJSON:
		switch s.class {
		case clJSON, clBytes:
			return sevOK, ""
		case clString, clText, clUUID, clDecimal:
			switch f {
			case famPostgres:
				return sevWarning, "only text that is valid JSON scans into " + g.name
			case famMySQL:
				return sevOK, "" // go-sql-driver/mysql returns text as bytes
			}
		}
		return sevError, ""
	case clBool:
		switch {
		case s.class == clBool:
			return sevOK, ""
		case s.class != clInt || f == famPostgres:
			return sevError, ""
		case f == famMySQL && s.bits == 8 && !s.unsigned:
			return sevOK, "" // BOOLEAN is TINYINT on MySQL
		}
		return sevWarning, "only 0 and 1 scan into " + g.name
	case clTime:
		if s.class == clTime {
			return sevOK, ""
		}
		return sevError, ""
	}
	return sevOK, ""
}

// paramVerdict judges binding a Go value of type g to a parameter the server typed s (PostgreSQL through
// pgx: the other engines do not type parameters).
func paramVerdict(s sqlType, g goType) (severity, string) {
	if !g.known || s.class == clUnknown {
		return sevOK, ""
	}
	switch g.class {
	case clInt:
		switch s.class {
		case clInt, clDecimal, clFloat, clJSON:
			return sevOK, ""
		}
	case clFloat:
		switch s.class {
		case clDecimal, clFloat, clJSON:
			return sevOK, ""
		case clInt:
			return sevWarning, "a fractional value does not fit the integer parameter"
		}
	case clString:
		switch s.class {
		case clString, clText, clBytes, clUUID:
			return sevOK, ""
		case clInt, clFloat, clDecimal, clBool, clTime, clJSON:
			return sevWarning, "the server parses the text, which fails unless it is a valid " + s.class.String() + " literal"
		}
	case clBytes:
		switch s.class {
		case clString, clText, clBytes, clUUID:
			return sevOK, ""
		case clJSON:
			return sevWarning, "only bytes that are valid JSON are accepted"
		}
	case clJSON:
		switch s.class {
		case clJSON, clString, clText, clBytes:
			return sevOK, ""
		case clUUID:
			return sevWarning, "only bytes that are a valid UUID are accepted"
		}
	case clBool:
		switch s.class {
		case clBool, clJSON:
			return sevOK, ""
		}
	case clTime:
		switch s.class {
		case clTime, clString, clText, clBytes, clJSON:
			return sevOK, ""
		}
	}
	return sevError, ""
}

// pgType classifies a PostgreSQL type by name (pg_type.typname; a domain is classified by its base type,
// an enum is text). typmod is the column's type modifier (the scale of a numeric).
func pgType(name string, typtype byte, typmod int32) sqlType {
	t := sqlType{name: name, scale: -1}
	if typtype == 'e' {
		t.class = clString
		return t
	}
	switch name {
	case "int2":
		t.class, t.bits = clInt, 16
	case "int4", "oid":
		t.class, t.bits = clInt, 32
	case "int8":
		t.class, t.bits = clInt, 64
	case "float4":
		t.class, t.bits = clFloat, 32
	case "float8":
		t.class, t.bits = clFloat, 64
	case "numeric":
		t.class = clDecimal
		if typmod >= 4 {
			t.scale = int((typmod - 4) & 0xffff)
		}
	case "text", "varchar", "bpchar", "char", "name", "citext":
		t.class = clString
	case "bytea":
		t.class = clBytes
	case "bool":
		t.class = clBool
	case "timestamp", "timestamptz", "date":
		t.class = clTime
	case "json", "jsonb":
		t.class = clJSON
	case "uuid":
		t.class = clUUID
	case "time", "timetz", "interval", "inet", "cidr", "macaddr", "macaddr8", "xml", "money", "bit", "varbit", "tsvector", "tsquery":
		t.class = clText
	default:
		if strings.HasPrefix(name, "_") { // an array
			t.class = clText
		}
	}
	return t
}

// mysqlType classifies a column type as go-sql-driver/mysql names it (ColumnType.DatabaseTypeName).
func mysqlType(name string, scale int) sqlType {
	t := sqlType{name: name, scale: scale}
	base := name
	if rest, ok := strings.CutPrefix(name, "UNSIGNED "); ok {
		base, t.unsigned = rest, true
	}
	switch base {
	case "TINYINT":
		t.class, t.bits = clInt, 8
	case "SMALLINT", "YEAR":
		t.class, t.bits = clInt, 16
	case "MEDIUMINT":
		t.class, t.bits = clInt, 24
	case "INT":
		t.class, t.bits = clInt, 32
	case "BIGINT":
		t.class, t.bits = clInt, 64
	case "FLOAT":
		t.class, t.bits = clFloat, 32
	case "DOUBLE":
		t.class, t.bits = clFloat, 64
	case "DECIMAL":
		t.class = clDecimal
	case "CHAR", "VARCHAR", "TEXT", "ENUM", "SET":
		t.class = clString
	case "BINARY", "VARBINARY", "BLOB", "BIT":
		t.class = clBytes
	case "DATE", "DATETIME", "TIMESTAMP":
		t.class = clTime
	case "TIME":
		t.class = clText
	case "JSON":
		t.class = clJSON
	}
	return t
}

// sqliteType classifies a declared SQLite column type by its affinity (https://sqlite.org/datatype3.html),
// except the date and time names, which modernc.org/sqlite scans as time.Time, and BOOLEAN. An expression
// has no declared type and is not checked.
func sqliteType(decl string) sqlType {
	t := sqlType{name: decl, scale: -1}
	u := strings.ToUpper(decl)
	switch {
	case u == "":
	case strings.HasPrefix(u, "DATE") || strings.HasPrefix(u, "TIMESTAMP"):
		t.class = clTime
	case strings.HasPrefix(u, "BOOL"):
		t.class = clBool
	case strings.Contains(u, "INT"):
		t.class = clInt // every SQLite integer is 64 bits wide: the declared width (INT, SMALLINT) is the user's intent
	case strings.Contains(u, "CHAR"), strings.Contains(u, "CLOB"), strings.Contains(u, "TEXT"):
		t.class = clString
	case strings.Contains(u, "BLOB"):
		t.class = clBytes
	case strings.Contains(u, "REAL"), strings.Contains(u, "FLOA"), strings.Contains(u, "DOUB"):
		t.class, t.bits = clFloat, 64
	default:
		t.class = clDecimal // NUMERIC affinity: an integer or a real
	}
	return t
}
