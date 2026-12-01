package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	clearing "github.com/CAFxX/sqlgen/examples/clearing_exchange"
	inventory "github.com/CAFxX/sqlgen/examples/ecommerce_inventory"
	ledger "github.com/CAFxX/sqlgen/examples/fintech_ledger"
	saas "github.com/CAFxX/sqlgen/examples/saas_multitenant"
	"github.com/CAFxX/sqlgen/verify"
)

// sqlgen-verify (module ../verify) against the engines: every configuration of the repository verifies clean
// against the schema its tests use, and a configuration with one mistake of each kind is reported precisely.
// `make verify` runs these tests.

var dialectRE = regexp.MustCompile(`(?m)^dialect:\s*(\w+)`)

// repoConfigs lists the repository's configuration files whose dialect an engine of family f runs: the
// PostgreSQL-protocol engines run the postgres and cockroachdb dialects, MySQL and TiDB the mysql one,
// MariaDB both mysql and mariadb, SQLite its own (the examples are verified separately, each against its
// own schema).
func repoConfigs(t *testing.T, f family) []string {
	t.Helper()
	var out []string
	for _, g := range []string{"*/sqlgen.yaml", "xpkg/*/sqlgen.yaml", "../internal/*/testdata/*/sqlgen.yaml"} {
		files, _ := filepath.Glob(g)
		for _, file := range files {
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			m := dialectRE.FindSubmatch(data)
			if m == nil {
				t.Fatalf("%s: no dialect", file)
			}
			ok := false
			switch d := string(m[1]); f {
			case famPostgres, famCockroach, famYugabyte:
				ok = d == "postgres" || d == "cockroachdb"
			case famMySQL, famTiDB:
				ok = d == "mysql"
			case famMariaDB:
				ok = d == "mysql" || d == "mariadb"
			case famSQLite:
				ok = d == "sqlite"
			}
			if ok {
				out = append(out, file)
			}
		}
	}
	if len(out) == 0 {
		t.Fatal("no configuration")
	}
	return out
}

// verifySchema creates every table the repository's configurations of e's family use, as the tests that run
// them create it (dropped at the end of the test).
func verifySchema(t *testing.T, e engine, db *sql.DB) {
	t.Helper()
	wide := "CREATE TABLE sg_wide (id BIGINT PRIMARY KEY"
	for i := 1; i < 12; i++ {
		wide += fmt.Sprintf(", c%d BIGINT NOT NULL", i)
	}
	ddls := []string{itemsDDL, wide + ")", fzDDL, "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, name VARCHAR(64) NOT NULL)"}
	switch {
	case e.isPG():
		ddls = append(ddls, fmt.Sprintf(fwdPgSrcDDL, "sg_fwd_src"), fmt.Sprintf(fwdPgSrcDDL, "sg_fwd_dst"))
	case e.isMySQL():
		ddls = append(ddls, fmt.Sprintf(fwdMySrcDDL, "sg_fwd_src"), fmt.Sprintf(fwdMySrcDDL, "sg_fwd_dst"),
			"CREATE TABLE sg_fwd_auto (id BIGINT AUTO_INCREMENT PRIMARY KEY, v BIGINT NOT NULL)")
	}
	for _, ddl := range ddls {
		name := strings.Fields(ddl)[2]
		mustExec(t, db, "DROP TABLE IF EXISTS "+name)
		mustExec(t, db, ddl)
		t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + name) })
	}
	setupTyped(t, e, db)
	crossSetup(t, db)
}

// knownFindings are product bugs that sqlgen-verify finds in the repository's configurations. Each is
// asserted to be reported (so it is not hidden and the entry goes when the bug is fixed); every other
// finding fails the test.
var knownFindings = []struct{ stmt, variant, contains string }{
	// The SelectCols projection drops an output column that the statement's ORDER BY names by its alias
	// (ORDER BY total): q.ScoreByParity(ctx, min, ScoreByParityColK) renders
	// "SELECT MOD(id, 2) AS k FROM sg_items ... ORDER BY total DESC", which every server engine rejects.
	{"ScoreByParity", "columns k", "does not prepare: "},
}

// checkClean fails the test on every finding of the configuration but the known ones, and on a known one
// that is not reported.
func checkClean(t *testing.T, ctx context.Context, cfg, dsn string) {
	t.Helper()
	findings, sum, err := verify.Check(ctx, cfg, dsn)
	if err != nil {
		t.Fatalf("%s: %v", cfg, err)
	}
	known := map[int]bool{}
	for _, f := range findings {
		isKnown := false
		for i, k := range knownFindings {
			if f.Statement == k.stmt && strings.HasPrefix(f.Variant, k.variant) && strings.Contains(f.Message, k.contains) {
				known[i], isKnown = true, true
			}
		}
		if !isKnown {
			t.Errorf("%s", f)
		}
	}
	for i, k := range knownFindings {
		if !known[i] && declares(t, cfg, k.stmt) {
			t.Errorf("%s: the known finding %+v is no longer reported: remove it from knownFindings", cfg, k)
		}
	}
	t.Logf("%s: %d statements, %d variants, %d prepared", cfg, sum.Statements, sum.Variants, sum.Prepared)
}

// declares reports whether the configuration file has a statement of that name.
func declares(t *testing.T, cfg, stmt string) bool {
	data, err := os.ReadFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return regexp.MustCompile(`(?m)^\s*- name: ` + regexp.QuoteMeta(stmt) + `\s*$`).Match(data)
}

func verifyCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// sqliteDB opens a new SQLite database file in a temporary directory with the DDL applied, and returns its
// DSN.
func sqliteDB(t *testing.T, ddl ...string) (*sql.DB, string) {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "verify.db")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, d := range ddl {
		mustExec(t, db, d)
	}
	return db, dsn
}

func TestVerifyRepoConfigsAreClean(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		verifySchema(t, e, db)
		ctx := verifyCtx(t)
		for _, cfg := range repoConfigs(t, e.family) {
			checkClean(t, ctx, cfg, os.Getenv(e.env))
		}
	})
	if sel := selectedEngines(); sel != nil && !sel["sqlite"] {
		return
	}
	t.Run("sqlite", func(t *testing.T) {
		ctx := verifyCtx(t)
		db, dsn := sqliteDB(t)
		verifySchema(t, sqliteEngine, db)
		for _, cfg := range repoConfigs(t, famSQLite) {
			checkClean(t, ctx, cfg, dsn)
		}
		for name, ddl := range map[string]string{"clearing_exchange": clearing.SchemaDDL, "ecommerce_inventory": inventory.SchemaDDL,
			"fintech_ledger": ledger.SchemaDDL, "saas_multitenant": saas.SchemaDDL} {
			_, dsn := sqliteDB(t, ddl)
			checkClean(t, ctx, filepath.Join("..", "examples", name, "sqlgen.yaml"), dsn)
		}
	})
}

// mistakesYAML has one mistake per statement (and one clean statement); %s is the dialect.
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

  - name: Clean
    kind: many
    args: struct
    sql: |
      SELECT v.id:int64, v.nick:*string, v.score:int64 FROM vt v
      WHERE v.grp IN (:grps:[]int64) AND :after:sqlgen.Seek
      ORDER BY :sort:sqlgen.Order(v.score, v.id)
`

type wantFinding struct {
	sev      verify.Severity
	stmt     string
	variant  string // prefix of the variant label
	line     int
	contains []string
	pgOnly   bool // only the PostgreSQL-protocol engines report it
}

var wantMistakes = []wantFinding{
	{verify.Error, "WrongType", "base", 6, []string{"column name is ", "but declared int64"}, false},
	{verify.Error, "NullableIntoValue", "base", 10, []string{"column nick can be NULL", "but declared string, which cannot hold NULL: declare *string"}, false},
	{verify.Error, "NullableSortColumn", "", 12, []string{"sort column nick", "can be NULL"}, false},
	{verify.Error, "TieBreakerNotUnique", "", 19, []string{"the last sort column grp (vt.grp) is not unique"}, false},
	{verify.Error, "UnknownColumnInBlock", "blocks ByX", 32, []string{"does not prepare: ", "nosuch"}, false},
	// only PostgreSQL types parameters
	{verify.Error, "TextParamFromInt", "base", 36, []string{"parameter :n ($1) is text on the server but bound from int64"}, true},
}

func TestVerifyReportsMistakes(t *testing.T) {
	run := func(t *testing.T, e engine, dialect, dsn string, ddl string, db *sql.DB) {
		mustExec(t, db, "DROP TABLE IF EXISTS vt")
		mustExec(t, db, ddl)
		t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS vt") })
		cfg := filepath.Join(t.TempDir(), "sqlgen.yaml")
		if err := os.WriteFile(cfg, fmt.Appendf(nil, mistakesYAML, dialect), 0o644); err != nil {
			t.Fatal(err)
		}
		findings, _, err := verify.Check(verifyCtx(t), cfg, dsn)
		if err != nil {
			t.Fatal(err)
		}
		var want []wantFinding
		for _, w := range wantMistakes {
			if !w.pgOnly || e.isPG() {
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
		if t.Failed() {
			for _, f := range findings {
				t.Logf("got: %s", f)
			}
		}
	}
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		text, dialect := "TEXT", "postgres"
		switch {
		case e.isMySQL():
			text, dialect = "VARCHAR(64)", "mysql"
		case e.family == famCockroach:
			dialect = "cockroachdb"
		}
		run(t, e, dialect, os.Getenv(e.env), "CREATE TABLE vt (id BIGINT PRIMARY KEY, name "+text+" NOT NULL, nick "+text+
			", score BIGINT NOT NULL, grp BIGINT NOT NULL)", db)
	})
	if sel := selectedEngines(); sel != nil && !sel["sqlite"] {
		return
	}
	t.Run("sqlite", func(t *testing.T) {
		db, dsn := sqliteDB(t)
		run(t, sqliteEngine, "sqlite", dsn, "CREATE TABLE vt (id INTEGER PRIMARY KEY, name TEXT NOT NULL, nick TEXT, score INTEGER NOT NULL, grp INTEGER NOT NULL)", db)
	})
}
