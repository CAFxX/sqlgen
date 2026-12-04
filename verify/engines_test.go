package verify

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/internal/testdb"
	"github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// The engine tests run on SQLite (an in-process file database: always, so `go test` covers the checks) and on
// every server engine whose DSN is set (SQLGEN_<NAME>_DSN, narrowed by SQLGEN_ENGINES like the integration
// module; `make verify` sets them for the compose engines). The tests create tables and functions of the same
// names and run side by side, each in a database of its own (internal/testdb), except on YugabyteDB.

func TestMain(m *testing.M) { testdb.Main(m) }

// ybTurn runs the YugabyteDB subtests one at a time, in the configured database: databases of their own would
// make the run several times longer there, mostly dropping them (over ten seconds each).
var ybTurn sync.Mutex

type testEngine struct {
	name, env string
	dialect   string // of the test configurations
	fam       family
	driver    string // database/sql driver of the scanning side
}

var testEngines = []testEngine{
	{"postgres15", "SQLGEN_POSTGRES15_DSN", "postgres", famPostgres, "pgx"},
	{"postgres18", "SQLGEN_POSTGRES18_DSN", "postgres", famPostgres, "pgx"},
	{"cockroach", "SQLGEN_COCKROACH_DSN", "cockroachdb", famPostgres, "pgx"},
	{"yugabyte", "SQLGEN_YUGABYTE_DSN", "postgres", famPostgres, "pgx"},
	{"mysql84", "SQLGEN_MYSQL84_DSN", "mysql", famMySQL, "mysql"},
	{"mysql97", "SQLGEN_MYSQL97_DSN", "mysql", famMySQL, "mysql"},
	{"mariadb1011", "SQLGEN_MARIADB1011_DSN", "mariadb", famMySQL, "mysql"},
	{"mariadb123", "SQLGEN_MARIADB123_DSN", "mariadb", famMySQL, "mysql"},
	{"tidb", "SQLGEN_TIDB_DSN", "mysql", famMySQL, "mysql"},
	{"sqlite", "", "sqlite", famSQLite, "sqlite"},
}

// forEachTestEngine runs fn against SQLite and every configured server engine, with a database/sql handle of
// the engine (MySQL with parseTime=true, as DOCS requires for time.Time) and the DSN Check takes.
func forEachTestEngine(t *testing.T, fn func(t *testing.T, e testEngine, db *sql.DB, dsn string)) {
	t.Helper()
	sel := strings.TrimSpace(os.Getenv("SQLGEN_ENGINES"))
	if sel != "" {
		for _, n := range strings.Split(sel, ",") {
			if !slices.ContainsFunc(testEngines, func(e testEngine) bool { return e.name == n }) {
				t.Fatalf("SQLGEN_ENGINES names an unknown engine %q", n)
			}
		}
	}
	for _, e := range testEngines {
		if sel != "" && !slices.Contains(strings.Split(sel, ","), e.name) {
			continue
		}
		dsn := os.Getenv(e.env)
		if e.name == "sqlite" {
			dsn = filepath.Join(t.TempDir(), "verify.db")
		}
		if dsn == "" {
			if sel != "" {
				t.Fatalf("SQLGEN_ENGINES names %s but %s is not set", e.name, e.env)
			}
			continue // every engine: those with a DSN
		}
		t.Run(e.name, func(t *testing.T) {
			dsn := dsn
			switch e.name {
			case "sqlite":
			case "yugabyte":
				ybTurn.Lock()
				t.Cleanup(ybTurn.Unlock) // the first cleanup, so it runs after fn's tables are dropped
			default:
				dsn = testdb.Own(t, e.name, dsn)
			}
			open := dsn
			if e.driver == "mysql" {
				cfg, err := mysql.ParseDSN(dsn)
				if err != nil {
					t.Fatal(err)
				}
				cfg.ParseTime = true
				open = cfg.FormatDSN()
			}
			db, err := sql.Open(e.driver, open)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			fn(t, e, db, dsn)
		})
	}
}

func exec(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// table creates a table (dropped at the end of the test).
func table(t *testing.T, db *sql.DB, name, ddl string) {
	t.Helper()
	exec(t, db, "DROP TABLE IF EXISTS "+name)
	exec(t, db, ddl)
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + name) })
}

// mistakesYAML has one mistake per statement, and clean statements; %s is the dialect.
const mistakesYAML = `package: mistakes
dialect: %s
statements:
  - name: WrongType
    kind: many
    sql: SELECT id:int64, name:int64 FROM vt

  - name: NullableIntoValue
    kind: many
    sql: SELECT id:int64, nick:string FROM vt

  - name: NullableSortColumn
    kind: many
    args: struct
    sql: |
      SELECT id:int64, nick:*string FROM vt
      ORDER BY :sort:sqlgen.Order(nick, id)

  - name: TieBreakerNotUnique
    kind: many
    args: struct
    sql: |
      SELECT id:int64, score:int64, grp:int64 FROM vt
      WHERE :after:sqlgen.Seek
      ORDER BY :sort:sqlgen.Order(score, grp)

  - name: UnknownColumnInBlock
    kind: many
    sql: |
      SELECT id:int64 FROM vt
      WHERE grp = :g:int64
        {?ByX: AND nosuch = :x:int64 }

  - name: TextParamFromInt
    kind: one
    sql: SELECT id:int64 FROM vt WHERE name = :n:int64

  - name: UniqueOnlyWithOthers
    kind: many
    args: struct
    sql: |
      SELECT score:int64, slot:int64 FROM vt
      ORDER BY :sort:sqlgen.Order(score, slot)

  - name: ComputedTieBreaker
    kind: many
    args: struct
    sql: |
      SELECT id:int64, id + 0 AS k:int64 FROM vt
      ORDER BY :sort:sqlgen.Order(k)

  - name: Clean
    kind: many
    args: struct
    sql: |
      SELECT v.id:int64, v.nick:*string, v.score:int64, COUNT(*) OVER () AS n:int64 FROM vt v
      WHERE v.grp IN (:grps:[]int64) {?Named: AND v.name = :name:string } AND :after:sqlgen.Seek
      ORDER BY :sort:sqlgen.Order(v.score, v.id)

  - name: Pick
    kind: subquery
    sql: SELECT id FROM vt WHERE grp = :g:int64

  - name: CleanComposed
    kind: many
    sql: SELECT id:int64 FROM vt WHERE id IN (:q:sqlgen.Query)

  - name: CleanInsert
    kind: exec
    sql: INSERT INTO vt (id, name, score, grp, slot) VALUES :rows:[]VtRow(ID:int64, Name:string, Score:int64, Grp:int64, Slot:int64)

  # columns of a CTE, of a derived table and of two tables (USING) are not resolved to one table column
  - name: CleanOrigins
    kind: many
    sql: |
      WITH c AS (SELECT id, nick FROM vt)
      SELECT c.id:int64, q.n:int64, grp:int64, c.nick:*string
      FROM c JOIN vt USING (id) JOIN vt2 USING (grp) JOIN (SELECT 1 AS n) q ON q.n = 1
`

type wantFinding struct {
	sev      Severity
	stmt     string
	variant  string // prefix of the variant label
	line     int
	contains []string
	pgOnly   bool // only the PostgreSQL-protocol engines report it
}

var wantMistakes = []wantFinding{
	{Error, "WrongType", "base", 6, []string{"column name is ", "but declared int64"}, false},
	{Error, "NullableIntoValue", "base", 10, []string{"column nick can be NULL", "but declared string, which cannot hold NULL: declare *string"}, false},
	{Error, "NullableSortColumn", "", 12, []string{"sort column nick", "can be NULL"}, false},
	{Error, "TieBreakerNotUnique", "", 19, []string{"the last sort column grp (vt.grp) is not unique"}, false},
	{Error, "UnknownColumnInBlock", "blocks ByX", 32, []string{"does not prepare: ", "nosuch"}, false},
	{Error, "TextParamFromInt", "base", 36, []string{"parameter :n ($1) is text on the server but bound from int64"}, true},
	{Warning, "UniqueOnlyWithOthers", "", 38, []string{"the last sort column slot (vt.slot) is unique only together with score"}, false},
	{Warning, "ComputedTieBreaker", "", 45, []string{"cannot check that the last sort column k is unique: it is not a column of a table"}, false},
}

func vtDDL(e testEngine) string {
	text := "TEXT"
	if e.fam == famMySQL {
		text = "VARCHAR(64)"
	}
	return "CREATE TABLE vt (id BIGINT PRIMARY KEY, name " + text + " NOT NULL, nick " + text +
		", score BIGINT NOT NULL, grp BIGINT NOT NULL, slot BIGINT NOT NULL, UNIQUE (score, slot))"
}

func TestCheckReportsMistakes(t *testing.T) {
	t.Parallel()
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		table(t, db, "vt", vtDDL(e))
		table(t, db, "vt2", "CREATE TABLE vt2 (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL)")
		cfg := filepath.Join(t.TempDir(), "sqlgen.yaml")
		if err := os.WriteFile(cfg, fmt.Appendf(nil, mistakesYAML, e.dialect), 0o644); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		findings, sum, err := Check(ctx, cfg, dsn)
		if err != nil {
			t.Fatal(err)
		}
		var want []wantFinding
		for _, w := range wantMistakes {
			if !w.pgOnly || e.fam == famPostgres {
				want = append(want, w)
			}
		}
		matched := make([]bool, len(findings))
	next:
		for _, w := range want {
			for i, f := range findings {
				if matched[i] || f.Statement != w.stmt || f.Severity != w.sev || !strings.HasPrefix(f.Variant, w.variant) || f.Line != w.line || f.File != cfg {
					continue
				}
				for _, s := range w.contains {
					if !strings.Contains(f.Message, s) {
						continue next
					}
				}
				matched[i] = true
				continue next
			}
			t.Errorf("missing: %+v", w)
		}
		for i, f := range findings {
			if !matched[i] {
				t.Errorf("unexpected: %s", f)
			}
		}
		errs, warns := 0, 0
		for _, w := range want {
			if w.sev == Error {
				errs++
			} else {
				warns++
			}
		}
		if sum.Statements != 13 || sum.Errors != errs || sum.Warnings != warns || sum.Prepared < sum.Variants {
			t.Errorf("summary %+v", sum)
		}
		if t.Failed() {
			for _, f := range findings {
				t.Logf("got: %s", f)
			}
		}
	})
}

// typesDDL creates a table with a column of each type the tables classify, per family, and one row of
// typical values.
var typesDDL = map[family][2]string{
	famPostgres: {`CREATE TABLE vtypes (i2 SMALLINT NOT NULL, i4 INT NOT NULL, i8 BIGINT NOT NULL, n NUMERIC(10,2) NOT NULL,
		n0 NUMERIC(10,0) NOT NULL, f4 REAL NOT NULL, f8 DOUBLE PRECISION NOT NULL, t TEXT NOT NULL, vc VARCHAR(8) NOT NULL,
		b BYTEA NOT NULL, bo BOOLEAN NOT NULL, ts TIMESTAMP NOT NULL, tz TIMESTAMPTZ NOT NULL, d DATE NOT NULL, tm TIME NOT NULL,
		j JSONB NOT NULL, u UUID NOT NULL)`,
		`INSERT INTO vtypes VALUES (7, 7, 7, 7.5, 7, 7.5, 7.5, 'abc', 'abc', '\x0102', true, '2024-01-02 03:04:05', '2024-01-02 03:04:05+00', '2024-01-02', '03:04:05', '{"a":1}',
		'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')`},
	famMySQL: {`CREATE TABLE vtypes (i1 TINYINT NOT NULL, i2 SMALLINT NOT NULL, i4 INT NOT NULL, i8 BIGINT NOT NULL,
		u8 BIGINT UNSIGNED NOT NULL, n DECIMAL(10,2) NOT NULL, n0 DECIMAL(10,0) NOT NULL, f4 FLOAT NOT NULL, f8 DOUBLE NOT NULL,
		t TEXT NOT NULL, vc VARCHAR(8) NOT NULL, b BLOB NOT NULL, vb VARBINARY(8) NOT NULL, bo BOOLEAN NOT NULL,
		ts TIMESTAMP NOT NULL, dt DATETIME NOT NULL, d DATE NOT NULL, tm TIME NOT NULL, y YEAR NOT NULL)`,
		`INSERT INTO vtypes VALUES (1, 7, 7, 7, 7, 7.5, 7, 7.5, 7.5, 'abc', 'abc', 'abc', 'abc', true, NOW(), NOW(), NOW(), NOW(), 2024)`},
	famSQLite: {`CREATE TABLE vtypes (i INTEGER NOT NULL, i4 INT NOT NULL, t TEXT NOT NULL, vc VARCHAR(8) NOT NULL, b BLOB NOT NULL,
		r REAL NOT NULL, n NUMERIC NOT NULL, dt DATETIME NOT NULL, bo BOOLEAN NOT NULL)`,
		`INSERT INTO vtypes VALUES (7, 7, 'abc', 'abc', x'0102', 7.5, 7.5, '2024-01-02 03:04:05', 1)`},
}

var scanTargets = []string{"int64", "int32", "int16", "uint64", "float64", "float32", "string", "[]byte", "bool", "time.Time", "json.RawMessage"}

func newTarget(goType string) any {
	switch goType {
	case "int64":
		return new(int64)
	case "int32":
		return new(int32)
	case "int16":
		return new(int16)
	case "uint64":
		return new(uint64)
	case "float64":
		return new(float64)
	case "float32":
		return new(float32)
	case "string":
		return new(string)
	case "[]byte":
		return new([]byte)
	case "bool":
		return new(bool)
	case "time.Time":
		return new(time.Time)
	}
	return new(json.RawMessage)
}

// The verdicts of resultVerdict follow the drivers: on every engine, a column described by the engine that
// the table calls an error does not scan into the Go type, and one it calls fine does (warnings are values
// that may or may not scan).
func TestEngineTypeTablesMatchTheDrivers(t *testing.T) {
	t.Parallel()
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		table(t, db, "vtypes", typesDDL[e.fam][0])
		exec(t, db, typesDDL[e.fam][1])
		ctx := context.Background()
		eng, err := open(ctx, e.dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.close()
		rows, err := db.Query("SELECT * FROM vtypes")
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		_ = rows.Close()
		checked := 0
		for _, c := range cols {
			q := "SELECT " + c + " FROM vtypes"
			st := &plan.Statement{Verb: "select", Columns: []plan.Column{{Name: c}}}
			d, err := eng.describe(ctx, st, nil, &plan.Render{SQL: q})
			if err != nil || len(d.cols) != 1 {
				t.Fatalf("%s: %v %+v", c, err, d)
			}
			typ := d.cols[0].typ
			if typ.class == clUnknown {
				t.Errorf("column %s: type %q is not classified", c, typ.name)
				continue
			}
			for _, g := range scanTargets {
				sev, _ := resultVerdict(e.fam, typ, parseGoType(g))
				if sev == sevWarning {
					continue
				}
				dst := newTarget(g)
				err := db.QueryRow(q).Scan(dst)
				checked++
				if (err != nil) != (sev == sevError) {
					t.Errorf("column %s (%s) into %s: verdict %d, scan error %v (scanned %v)", c, typ.name, g, sev, err, reflect.ValueOf(dst).Elem())
				}
			}
		}
		t.Logf("%d verdicts checked against the driver", checked)
	})
}

// An engine whose connection is gone fails with an error that aborts the check, not with a finding.
func TestEnginesFailOnALostConnection(t *testing.T) {
	t.Parallel()
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		ctx := context.Background()
		eng, err := open(ctx, e.dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
		eng.close()
		for _, st := range []*plan.Statement{{Verb: "select", Columns: []plan.Column{{Name: "x"}}}, {}} {
			if _, err := eng.describe(ctx, st, nil, &plan.Render{SQL: "SELECT 1"}); err == nil || isSQLError(err) {
				t.Errorf("describe: %v", err)
			}
		}
		if _, err := eng.uniqueKeys(ctx, origin{table: "t", column: "c", tableKey: uint32(1)}); err == nil {
			t.Error("uniqueKeys")
		}
	})
}

// On MySQL, a statement that returns rows but is not a SELECT / INSERT / UPDATE / DELETE is not run, and one
// that fails when it runs is not described: both are notes (warnings), not errors.
func TestMySQLNotes(t *testing.T) {
	t.Parallel()
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		if e.fam != famMySQL {
			t.Skip("MySQL only")
		}
		ctx := context.Background()
		eng, err := open(ctx, e.dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.close()
		st := &plan.Statement{Columns: []plan.Column{{Name: "x"}}}
		d, err := eng.describe(ctx, st, nil, &plan.Render{SQL: "SELECT 1 AS x"})
		if err != nil || d.colsKnown || !strings.Contains(d.note, "only SELECT and INSERT / UPDATE / DELETE ... RETURNING statements are run") {
			t.Errorf("%+v %v", d, err)
		}
		table(t, db, "vnote", "CREATE TABLE vnote (id INT PRIMARY KEY)")
		exec(t, db, "INSERT INTO vnote VALUES (1)")
		st.Verb = "insert" // the value of each argument's type is 1, a duplicate key
		d, err = eng.describe(ctx, st, nil, &plan.Render{SQL: "INSERT INTO vnote (id) VALUES (?)", Args: []plan.Arg{{Name: ":id", GoType: "int64"}}})
		if err != nil || d.colsKnown || !strings.Contains(d.note, "running it with placeholder values (rolled back) failed") {
			t.Errorf("%+v %v", d, err)
		}
		if e.dialect == "mariadb" { // a NULL argument (of a type of the user's) in the WHERE of a DELETE ... RETURNING
			st.Verb = "delete"
			d, err = eng.describe(ctx, st, nil, &plan.Render{SQL: "DELETE FROM vnote WHERE id = ? RETURNING id AS x", Args: []plan.Arg{{Name: ":id", GoType: "uuid.UUID"}}})
			if err != nil || d.colsKnown || !strings.Contains(d.note, "returned no result set") {
				t.Errorf("%+v %v", d, err)
			}
		}
	})
}

// A PostgreSQL domain is classified by its base type and an enum as text; a view's columns say nothing about
// NULLs.
func TestPostgresDomainsEnumsAndViews(t *testing.T) {
	t.Parallel()
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		if e.dialect != "postgres" {
			t.Skip("PostgreSQL only (CockroachDB has no domains)")
		}
		for _, q := range []string{"DROP VIEW IF EXISTS vdv", "DROP TABLE IF EXISTS vdt", "DROP DOMAIN IF EXISTS vdom", "DROP TYPE IF EXISTS vmood",
			"CREATE DOMAIN vdom AS bigint", "CREATE TYPE vmood AS ENUM ('a', 'b')", "CREATE TABLE vdt (d vdom, m vmood NOT NULL)",
			"CREATE VIEW vdv AS SELECT d, m FROM vdt"} {
			exec(t, db, q)
		}
		t.Cleanup(func() {
			for _, q := range []string{"DROP VIEW vdv", "DROP TABLE vdt", "DROP DOMAIN vdom", "DROP TYPE vmood"} {
				_, _ = db.Exec(q)
			}
		})
		ctx := context.Background()
		eng, err := open(ctx, e.dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.close()
		for _, from := range []string{"vdt", "vdv"} {
			d, err := eng.describe(ctx, &plan.Statement{}, nil, &plan.Render{SQL: "SELECT d, m FROM " + from})
			if err != nil {
				t.Fatal(err)
			}
			dc, mc := d.cols[0], d.cols[1]
			if dc.typ.class != clInt || dc.typ.name != "int8" || mc.typ.class != clString {
				t.Errorf("%s: %+v %+v", from, dc.typ, mc.typ)
			}
			wantD, wantM := nullable, notNull
			if from == "vdv" {
				wantD, wantM = nullUnknown, nullUnknown
			}
			if dc.null != wantD || mc.null != wantM {
				t.Errorf("%s: null %v %v", from, dc.null, mc.null)
			}
		}
	})
}

// The verdicts of paramVerdict follow pgx: a parameter type the table rejects for a Go value does not accept
// it, and one it accepts does.
func TestPostgresParamTableMatchesPgx(t *testing.T) {
	t.Parallel()
	samples := map[string]any{"int64": int64(7), "float64": 7.5, "string": "abc", "[]byte": []byte("abc"), "bool": true,
		"time.Time": time.Now(), "json.RawMessage": json.RawMessage(`{"a":1}`)}
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		if e.fam != famPostgres {
			t.Skip("only PostgreSQL types parameters")
		}
		ctx := context.Background()
		eng, err := open(ctx, e.dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.close()
		checked := 0
		for _, pt := range []string{"int2", "int4", "int8", "numeric", "float8", "text", "varchar", "bytea", "bool", "timestamp", "timestamptz", "date", "jsonb", "uuid"} {
			q := "SELECT ($1::" + pt + ") IS NULL"
			d, err := eng.describe(ctx, &plan.Statement{}, nil, &plan.Render{SQL: q})
			if err != nil || len(d.params) != 1 {
				t.Fatalf("%s: %v", pt, err)
			}
			for g, v := range samples {
				sev, _ := paramVerdict(d.params[0], parseGoType(g))
				if sev == sevWarning || (sev == sevOK && d.params[0].class != parseGoType(g).class) {
					continue // an accepted cross-class value must be a valid literal, which these samples are not
				}
				var isNull bool
				err := db.QueryRow(q, v).Scan(&isNull)
				checked++
				if (err != nil) != (sev == sevError) {
					t.Errorf("%s from %s: verdict %d, bind error %v", pt, g, sev, err)
				}
			}
		}
		t.Logf("%d verdicts checked against pgx", checked)
	})
}
