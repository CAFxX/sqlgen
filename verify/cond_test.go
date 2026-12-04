package verify

import (
	"context"
	"strings"
	"testing"
)

// A condition of a statement is verified as its own variant: the statement's columns plus the condition's
// computed column, which no declared column accounts for.
func TestCheckerCondVariantHasOneHiddenColumn(t *testing.T) {
	t.Parallel()
	p := mustPlan(t, `package: p
dialect: postgres
statements:
  - name: Get
    kind: one
    sql: SELECT a:int64 FROM t WHERE b = :b:int64
    conds:
      - name: Big
        sql: a > :n:int64
`)
	var seen []string
	eng := &fakeEngine{fam: famPostgres, fn: func(sql string) (*description, error) {
		seen = append(seen, sql)
		cols := []column{int64Col("a", notNull, origin{})}
		if strings.Contains(sql, "_sqlgen_wc1") {
			cols = append(cols, int64Col("_sqlgen_wc1", notNull, origin{}))
		}
		return &description{colsKnown: true, cols: cols}, nil
	}}
	fs, _, err := run(context.Background(), eng, p, "x.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(fs) != 0 {
		t.Fatalf("findings:\n%s", messages(fs))
	}
	if len(seen) != 2 || !strings.Contains(seen[1], "CASE WHEN (a > $2) THEN 1 ELSE 0 END AS _sqlgen_wc1") {
		t.Fatalf("rendered %q", seen)
	}
	// a server that does not return the column is reported with the condition named
	eng.fn = func(string) (*description, error) {
		return &description{colsKnown: true, cols: []column{int64Col("a", notNull, origin{})}}, nil
	}
	fs, _, _ = run(context.Background(), eng, p, "x.yaml")
	if !strings.Contains(messages(fs), "cond Big") || !strings.Contains(messages(fs), "returns 1 columns (a) but declares 2 (a, and the column of the condition)") {
		t.Fatalf("findings:\n%s", messages(fs))
	}
}
