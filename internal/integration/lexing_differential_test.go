package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/CAFxX/sqlgen/internal/gen"
)

// lexCase is one adversarial statement: sqlgen must either refuse it (refused: a fragment of the error) or
// generate SQL in which the server counts exactly params placeholders, the one written :b:int64 included.
type lexCase struct {
	name, sql string
	params    int
	refused   string
}

var lexCases = map[string][]lexCase{
	"mysql": {
		{"hash comment", "SELECT 1 AS one:int64 # :a:int64\n, :b:int64 AS b:int64", 1, ""},
		{"dash comment", "SELECT 1 AS one:int64 -- :a:int64\n, :b:int64 AS b:int64", 1, ""},
		{"dash without blank is an operator", "SELECT 1 --:a:int64\n AS one:int64, :b:int64 AS b:int64", 2, ""},
		{"doubled quote", "SELECT 'it''s :a' AS s:string, :b:int64 AS b:int64", 1, ""},
		{"double-quoted string", `SELECT "x :a:int64" AS s:string, :b:int64 AS b:int64`, 1, ""},
		{"escaped backslash", `SELECT 'a\\' AS s:string, :b:int64 AS b:int64`, 1, ""},
		{"block comment", "SELECT /* :a:int64 # */ :b:int64 AS b:int64", 1, ""},
		{"hint", "SELECT /*+ MAX_EXECUTION_TIME(1000) */ :b:int64 AS b:int64", 1, ""},
		{"backtick identifier", "SELECT `x:a` AS v:int64, :b:int64 AS b:int64 FROM (SELECT 1 AS `x:a`) AS t", 1, ""},
		{"versioned comment with a parameter", "SELECT :b:int64 AS b:int64 /*!99999 , :a:int64 */", 0, "cannot hold a parameter"},
		{"escaped quote", `SELECT 'a\' AS s:string, :b:int64 AS b:int64, '\' AS t:string`, 0, "NO_BACKSLASH_ESCAPES"},
	},
	"postgres": {
		{"nested comments and a dollar quote", "SELECT 1 AS one:int64 /* a /* :x:int64 */ b */, $q$ :y:int64 $q$ AS s:string, CAST(:b:int64 AS bigint) AS b:int64", 1, ""},
		{"escape string", `SELECT E'it\'s :a:int64' AS s:string, CAST(:b:int64 AS bigint) AS b:int64`, 1, ""},
		{"dash comment", "SELECT 1 AS one:int64 --:a:int64\n, CAST(:b:int64 AS bigint) AS b:int64", 1, ""},
		{"quoted identifier", `SELECT "c:x" AS v:int64, CAST(:b:int64 AS bigint) AS b:int64 FROM (SELECT 1 AS "c:x") AS t`, 1, ""},
		{"backslash in a standard string", `SELECT 'C:\x' AS s:string, CAST(:b:int64 AS bigint) AS b:int64`, 1, ""},
		{"hash is an operator", "SELECT 2 # 1 AS v:int64, CAST(:b:int64 AS bigint) AS b:int64", 1, ""},
		{"backslash before the quote", `SELECT 'C:\' AS s:string, CAST(:b:int64 AS bigint) AS b:int64`, 0, "standard_conforming_strings"},
	},
	"sqlite": {
		{"bracket identifier", "SELECT [x:a] AS v:int64, :b:int64 AS b:int64 FROM (SELECT 1 AS [x:a])", 1, ""},
		{"backslash", `SELECT 'C:\' AS s:string, :b:int64 AS b:int64`, 1, ""},
		{"comments", "SELECT 1 AS one:int64 /* :a:int64 */, :b:int64 AS b:int64 -- :c:int64", 1, ""},
		{"at parameter", "SELECT @a AS v:int64, :b:int64 AS b:int64", 0, "is a parameter on SQLite"},
	},
}

var staticSQLRE = regexp.MustCompile(`StaticSQL: ("(?:[^"\\]|\\.)*")`)

// generatedSQL generates one statement and returns the SQL its descriptor sends, or the generator's error.
func generatedSQL(dialect, text string) (string, error) {
	src, err := gen.Generate(gen.Config{PackageName: "p", Dialect: dialect, Statements: []gen.StatementSpec{{Name: "S", Kind: gen.KindMany, SQL: text}}})
	if err != nil {
		return "", err
	}
	m := staticSQLRE.FindSubmatch(src)
	if m == nil {
		return "", fmt.Errorf("no StaticSQL in the generated code")
	}
	return strconv.Unquote(string(m[1]))
}

// serverParams prepares q on the server and returns how many parameters the server counts in it (-1 when the
// driver does not say).
func serverParams(ctx context.Context, db *sql.DB, q string) (int, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	n := -1
	err = conn.Raw(func(dc any) error {
		if pc, ok := dc.(*stdlib.Conn); ok {
			sd, err := pc.Conn().Prepare(ctx, "", q)
			if err != nil {
				return err
			}
			n = len(sd.ParamOIDs)
			return nil
		}
		st, err := dc.(driver.ConnPrepareContext).PrepareContext(ctx, q)
		if err != nil {
			return err
		}
		n = st.NumInput()
		return st.Close()
	})
	return n, err
}

// The generator reads every adversarial statement as the server does (review 2026-12-03, F1-F3, F7): the
// server's own count of the placeholders of the generated SQL (a server-side prepare) is the generator's,
// and the value bound to :b comes back as column b. A text the server could read two ways is refused.
func TestRealEngineLexingMatchesTheServer(t *testing.T) {
	t.Parallel()
	run := func(t *testing.T, dialect string, cases []lexCase, db *sql.DB) {
		ctx := context.Background()
		for _, c := range cases {
			q, err := generatedSQL(dialect, c.sql)
			if c.refused != "" {
				if err == nil || !strings.Contains(err.Error(), c.refused) {
					t.Errorf("%s: err = %v, want one containing %q", c.name, err, c.refused)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
				continue
			}
			n, err := serverParams(ctx, db, q)
			if err != nil {
				t.Errorf("%s: prepare %q: %v", c.name, q, err)
				continue
			}
			if n >= 0 && n != c.params {
				t.Errorf("%s: the server counts %d parameters in %q, sqlgen binds %d", c.name, n, q, c.params)
			}
			args := make([]any, c.params)
			for i := range args {
				args[i] = int64(40 + i)
			}
			args[c.params-1] = int64(42) // :b is the last parameter of every case
			rows, err := db.QueryContext(ctx, q, args...)
			if err != nil {
				t.Errorf("%s: %q: %v", c.name, q, err)
				continue
			}
			cols, _ := rows.Columns()
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if !rows.Next() {
				t.Errorf("%s: no row (%v)", c.name, rows.Err())
			} else if err := rows.Scan(ptrs...); err != nil {
				t.Errorf("%s: scan: %v", c.name, err)
			} else {
				for i, col := range cols {
					if col != "b" {
						continue
					}
					if got := fmt.Sprint(vals[i]); got != "42" && got != "[52 50]" {
						t.Errorf("%s: column b = %v, want 42", c.name, vals[i])
					}
				}
			}
			_ = rows.Close()
		}
	}
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		dialect := map[family]string{famPostgres: "postgres", famYugabyte: "postgres", famCockroach: "cockroachdb", famMySQL: "mysql", famTiDB: "mysql", famMariaDB: "mariadb"}[e.family]
		cases := lexCases["postgres"]
		if e.isMySQL() {
			cases = lexCases["mysql"]
		}
		run(t, dialect, cases, db)
	})
	t.Run("sqlite", func(t *testing.T) {
		db, err := sql.Open("sqlite", "file::memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		run(t, "sqlite", lexCases["sqlite"], db)
	})
}
