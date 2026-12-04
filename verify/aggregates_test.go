package verify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/internal/sqlfunc"
)

func TestCheckerChunkedCalls(t *testing.T) {
	t.Parallel()
	p := mustPlan(t, `package: p
dialect: postgres
statements:
  - name: Chunked
    kind: many
    scalar_functions: [app.agg, hidden, plain]
    sql: |
      SELECT app.agg(a) AS a:int64, hidden(a) AS b:int64, plain(a) AS c:int64, upper(a) AS d:string, lower(a) AS e:string, t.rowagg AS f:int64
      FROM t WHERE id IN (:ids:[]int64)
`)
	eng := &fakeEngine{fam: famPostgres,
		fn:         func(string) (*description, error) { return &description{}, nil },
		aggregates: map[string]string{"agg": "app.agg", "hidden": "?no access", "upper": "public.upper", "lower": "?ignored", "rowagg": "public.rowagg"}}
	fs, sum, err := run(context.Background(), eng, p, "x.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := messages(fs)
	for _, want := range []string{
		"x.yaml:4: error: Chunked: scalar_functions lists app.agg, but app.agg is an aggregate",
		"x.yaml:4: warning: Chunked: cannot check that hidden, listed in scalar_functions, is not an aggregate: no access",
		"x.yaml:4: warning: Chunked: calls upper(), which sqlgen takes for the built-in function, but public.upper is an aggregate",
		"x.yaml:4: warning: Chunked: reads t.rowagg, and public.rowagg is an aggregate function over a row",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if sum.Errors != 1 || sum.Warnings != 3 {
		t.Errorf("summary %+v:\n%s", sum, got)
	}
	eng.aggErr = errors.New("connection lost")
	if _, _, err := run(context.Background(), eng, p, "x.yaml"); err == nil || !strings.Contains(err.Error(), "statement Chunked: connection lost") {
		t.Errorf("a failing catalog: %v", err)
	}
}

// userFunctionsDDL creates, per dialect, a user aggregate (where SQL can) and a user scalar function.
var userFunctionsDDL = map[string]struct{ aggregate, scalar, shadow, row, domain []string }{
	"postgres": {
		aggregate: []string{"DROP AGGREGATE IF EXISTS vf_total(bigint)", "CREATE AGGREGATE vf_total(bigint) (sfunc = int8pl, stype = bigint, initcond = '0')"},
		scalar:    []string{"CREATE OR REPLACE FUNCTION vf_twice(x bigint) RETURNS bigint LANGUAGE sql AS 'SELECT 2 * x'"},
		shadow:    []string{"DROP AGGREGATE IF EXISTS abs(boolean)", "CREATE AGGREGATE abs(boolean) (sfunc = booland_statefunc, stype = boolean)"},
		// an aggregate over a row of vf_t, which vf_t.vf_rows calls
		row: []string{"CREATE OR REPLACE FUNCTION vf_row(s bigint, r vf_t) RETURNS bigint LANGUAGE sql AS 'SELECT s + r.n'",
			"DROP AGGREGATE IF EXISTS vf_rows(vf_t)", "CREATE AGGREGATE vf_rows(vf_t) (sfunc = vf_row, stype = bigint, initcond = '0')"},
		// an aggregate over a domain of a domain of the row of vf_t, which vf_t.vf_domrows calls too
		domain: []string{"CREATE DOMAIN vf_dom AS vf_t", "CREATE DOMAIN vf_dom2 AS vf_dom",
			"CREATE FUNCTION vf_domrow(s bigint, r vf_dom2) RETURNS bigint LANGUAGE sql AS 'SELECT s + (r).n'",
			"CREATE AGGREGATE vf_domrows(vf_dom2) (sfunc = vf_domrow, stype = bigint, initcond = '0')"},
	},
	"mariadb": {
		aggregate: []string{"DROP FUNCTION IF EXISTS vf_total", `CREATE AGGREGATE FUNCTION vf_total(x BIGINT) RETURNS BIGINT
			BEGIN
				DECLARE s BIGINT DEFAULT 0;
				DECLARE CONTINUE HANDLER FOR NOT FOUND RETURN s;
				LOOP FETCH GROUP NEXT ROW; SET s = s + x; END LOOP;
			END`},
		scalar: []string{"DROP FUNCTION IF EXISTS vf_twice", "CREATE FUNCTION vf_twice(x BIGINT) RETURNS BIGINT DETERMINISTIC RETURN 2 * x"},
	},
	"mysql": {
		scalar: []string{"DROP FUNCTION IF EXISTS vf_twice", "CREATE FUNCTION vf_twice(x BIGINT) RETURNS BIGINT DETERMINISTIC RETURN 2 * x"},
	},
}

// TestCheckUserAggregates: scalar_functions is checked against the engine's catalog, and sqlfunc's list of
// aggregates is complete for it.
func TestCheckUserAggregates(t *testing.T) {
	t.Parallel()
	forEachTestEngine(t, func(t *testing.T, e testEngine, db *sql.DB, dsn string) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		eng, err := open(ctx, e.dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.close()
		lookup := func(c plan.Call) string {
			found, note, err := eng.aggregate(ctx, c)
			if err != nil || note != "" {
				t.Fatalf("aggregate(%+v): %q %v", c, note, err)
			}
			return found
		}
		if got := lookup(plan.Call{Name: "vf_nothing", Declared: true}); got != "" {
			t.Errorf("a function that does not exist: %q", got)
		}
		var catalog string
		switch e.fam {
		case famPostgres:
			catalog = "SELECT DISTINCT proname::text FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE nspname = 'pg_catalog' AND prokind = 'a'"
		case famSQLite: // type w also covers the functions that are window functions only
			catalog = "SELECT DISTINCT name FROM pragma_function_list WHERE type IN ('a', 'w') AND name NOT IN ('row_number', 'ntile', 'lag', 'lead', 'first_value', 'last_value', 'nth_value', 'rank', 'dense_rank', 'percent_rank', 'cume_dist')"
		}
		if catalog != "" {
			rows, err := db.QueryContext(ctx, catalog)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for rows.Next() {
				var n string
				if err := rows.Scan(&n); err != nil {
					t.Fatal(err)
				}
				names = append(names, n)
			}
			if err := rows.Err(); err != nil || !slices.Contains(names, "sum") {
				t.Fatalf("catalog: %v %v", names, err)
			}
			for _, n := range names {
				if !sqlfunc.IsAggregate(e.dialect, n) {
					t.Errorf("built-in aggregate %s is missing from sqlfunc", n)
				}
			}
			if lookup(plan.Call{Name: "sum", Declared: true}) == "" || lookup(plan.Call{Name: "lower"}) != "" {
				t.Error("the lookup of built-ins is wrong")
			}
		}
		ddl, ok := userFunctionsDDL[e.dialect]
		if !ok || e.name == "tidb" { // no user functions in SQL
			return
		}
		table(t, db, "vf_t", "CREATE TABLE vf_t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, b BOOLEAN NOT NULL)")
		// registered first: what depends on vf_t would keep it, also after a setup that failed half way
		t.Cleanup(func() {
			drop := []string{"DROP FUNCTION IF EXISTS vf_twice"}
			switch e.dialect {
			case "postgres":
				drop = append(drop, "DROP AGGREGATE IF EXISTS vf_total(bigint)", "DROP AGGREGATE IF EXISTS abs(boolean)",
					"DROP AGGREGATE IF EXISTS vf_rows(vf_t)", "DROP FUNCTION IF EXISTS vf_row(bigint, vf_t)",
					// CASCADE takes the function and aggregate over the domains along
					"DROP DOMAIN IF EXISTS vf_dom2 CASCADE", "DROP DOMAIN IF EXISTS vf_dom CASCADE")
			case "mariadb":
				drop = append(drop, "DROP FUNCTION IF EXISTS vf_total")
			}
			for _, q := range drop {
				_, _ = db.Exec(q)
			}
		})
		for _, q := range slices.Concat(ddl.aggregate, ddl.scalar, ddl.shadow, ddl.row, ddl.domain) {
			exec(t, db, q)
		}
		stmts := `package: p
dialect: %s
statements:
  - name: Scalar
    kind: many
    scalar_functions: [vf_twice]
    sql: SELECT vf_twice(n) AS v:int64 FROM vf_t WHERE id IN (:ids:[]int64)
`
		want := map[string]Severity{}
		if ddl.aggregate != nil {
			stmts += `  - name: Wrong
    kind: many
    scalar_functions: [vf_total]
    sql: SELECT vf_total(n) AS v:int64 FROM vf_t WHERE id IN (:ids:[]int64)
`
			want["Wrong"] = Error
		}
		if ddl.shadow != nil {
			stmts += `  - name: Shadowed
    kind: many
    sql: SELECT abs(n) AS v:int64 FROM vf_t WHERE id IN (:ids:[]int64)
`
			want["Shadowed"] = Warning
		}
		if ddl.row != nil {
			stmts += `  - name: Attribute
    kind: many
    sql: SELECT vf_t.vf_rows AS v:int64 FROM vf_t WHERE vf_t.id IN (:ids:[]int64)
  - name: Column
    kind: many
    sql: SELECT vf_t.n AS v:int64 FROM vf_t WHERE vf_t.id IN (:ids:[]int64)
`
			want["Attribute"] = Warning
		}
		if ddl.domain != nil {
			stmts += `  - name: Domain
    kind: many
    sql: SELECT vf_t.vf_domrows AS v:int64 FROM vf_t WHERE vf_t.id IN (:ids:[]int64)
`
			want["Domain"] = Warning
		}
		cfg := filepath.Join(t.TempDir(), "sqlgen.yaml")
		if err := os.WriteFile(cfg, fmt.Appendf(nil, stmts, e.dialect), 0o644); err != nil {
			t.Fatal(err)
		}
		findings, _, err := Check(ctx, cfg, dsn)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]Severity{}
		for _, f := range findings {
			if strings.Contains(f.Message, "aggregate") {
				got[f.Statement] = f.Severity
			} else if f.Severity == Error {
				t.Errorf("unexpected: %s", f)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("findings %v, want %v:\n%s", got, want, messages(findings))
		}
	})
}
