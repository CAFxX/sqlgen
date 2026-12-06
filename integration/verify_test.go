package integration

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/directory"
	"github.com/CAFxX/sqlgen/examples/ledger"
	"github.com/CAFxX/sqlgen/internal/testfixtures/clearing"
	"github.com/CAFxX/sqlgen/internal/testfixtures/inventory"
	"github.com/CAFxX/sqlgen/verify"
)

// sqlgen-verify (module ../verify) against the engines: every configuration of the repository verifies clean
// against the schema its tests use (the verify module's own tests check that mistakes are reported). `make
// verify` runs this test.

// repoConfigs lists the repository's configuration files whose dialect an engine of family f runs: the
// PostgreSQL-protocol engines run the postgres and cockroachdb dialects, MySQL and TiDB the mysql one,
// MariaDB both mysql and mariadb, SQLite its own (the examples and internal/testfixtures are verified
// separately, each against its own schema).
func repoConfigs(t *testing.T, f family) []string {
	t.Helper()
	var out []string
	for _, g := range []string{"*/sqlgen.yaml", "xpkg/*/sqlgen.yaml", "../internal/*/testdata/*/sqlgen.yaml"} {
		files, _ := filepath.Glob(g)
		for _, file := range files {
			if file == filepath.Join("typq", "sqlgen.yaml") {
				// The type matrix binds text to every server type on purpose (json, numeric, enum, arrays,
				// ...), which sqlgen-verify rightly warns about; TestRealEngineServerTypedParams checks it.
				continue
			}
			c := parseConfig(t, file)
			ok := false
			switch d := c.Dialect; f {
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
	ddls = append(ddls, ksDDL...)
	switch {
	case e.isPG():
		ddls = append(ddls, fmt.Sprintf(fwdPgSrcDDL, "sg_fwd_src"), fmt.Sprintf(fwdPgSrcDDL, "sg_fwd_dst"))
		ddls = append(ddls, cteDDL...)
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
var knownFindings = []struct{ stmt, variant, contains string }{}

// checkClean fails the test on every finding of the configuration but the known ones, and on a known one
// that is not reported.
// writeShareProof makes TestVerifyRepoConfigsAreClean rewrite the share proof of every configuration that
// names one from PostgreSQL 18 (sqlgen-verify -write-share-proof), before scripts/sqlgen-all.sh regenerates
// the code: SQLGEN_ENGINES=postgres18 go test -run TestVerifyRepoConfigsAreClean . -args -write-share-proof.
// The other engines then check the proof.
var writeShareProof = flag.Bool("write-share-proof", false, "rewrite the share proofs from postgres18")

func checkClean(t *testing.T, ctx context.Context, cfg, dsn string, prove bool) {
	t.Helper()
	check := verify.Check
	if prove {
		check = verify.Prove
	}
	findings, sum, err := check(ctx, cfg, dsn)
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

// parseConfig reads a configuration file.
func parseConfig(t *testing.T, file string) sqlgen.Config {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	c, err := sqlgen.ParseYAML(data)
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	return c
}

// declares reports whether the configuration file has a statement of that name.
func declares(t *testing.T, cfg, stmt string) bool {
	return slices.ContainsFunc(parseConfig(t, cfg).Statements, func(s sqlgen.StatementSpec) bool { return s.Name == stmt })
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
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		verifySchema(t, e, db)
		ctx := verifyCtx(t)
		for _, cfg := range repoConfigs(t, e.family) {
			prove := *writeShareProof && e.name == "postgres18" && parseConfig(t, cfg).ShareProof != ""
			checkClean(t, ctx, cfg, e.dsn, prove)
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
			checkClean(t, ctx, cfg, dsn, false)
		}
		for dir, ddl := range map[string]string{
			"../examples/ledger":                 ledger.SchemaDDL,
			"../examples/directory":              directory.SchemaDDL,
			"../internal/testfixtures/clearing":  clearing.SchemaDDL,
			"../internal/testfixtures/inventory": inventory.SchemaDDL,
		} {
			_, dsn := sqliteDB(t, ddl)
			checkClean(t, ctx, filepath.Join(dir, "sqlgen.yaml"), dsn, false)
		}
	})
}
