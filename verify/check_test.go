package verify

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/plan"
)

// fakeEngine answers describe from a function of the rendered SQL, for the checks the real engines cannot be
// made to reach (a server that renames a column, a parameter count that disagrees, a failing catalog).
type fakeEngine struct {
	fam     family
	fn      func(sql string) (*description, error)
	keys    [][]string
	keysErr error
	// aggregates answers aggregate by the name of the call: an aggregate's name, or "?note".
	aggregates map[string]string
	aggErr     error
}

func (f *fakeEngine) aggregate(_ context.Context, call plan.Call) (string, string, error) {
	a := f.aggregates[call.Name]
	if note, ok := strings.CutPrefix(a, "?"); ok {
		return "", note, f.aggErr
	}
	return a, "", f.aggErr
}

func (f *fakeEngine) family() family { return f.fam }
func (f *fakeEngine) close()         {}

func (f *fakeEngine) describe(_ context.Context, _ *plan.Statement, _ *plan.Variant, r *plan.Render) (*description, error) {
	return f.fn(r.SQL)
}

func (f *fakeEngine) uniqueKeys(context.Context, origin) ([][]string, error) {
	return f.keys, f.keysErr
}

func mustPlan(t *testing.T, yaml string) *plan.Plan {
	t.Helper()
	p, err := plan.FromYAML("", []byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func int64Col(name string, null nullability, o origin) column {
	return column{name: name, typ: sqlType{name: "int8", class: clInt, bits: 64, scale: -1}, null: null, origin: o}
}

func messages(fs []Finding) string {
	var b strings.Builder
	for _, f := range fs {
		b.WriteString(f.String())
		b.WriteByte('\n')
	}
	return b.String()
}

func TestCheckerFindings(t *testing.T) {
	t.Parallel()
	p := mustPlan(t, `package: p
dialect: postgres
statements:
  - name: Renamed
    kind: many
    sql: SELECT a:int64, b:string FROM t
  - name: Short
    kind: one
    sql: SELECT a:int64 FROM t
  - name: Params
    kind: exec
    sql: UPDATE t SET a = :a:int64 WHERE b = :b:string
  - name: Unknown
    kind: many
    sql: SELECT a:int64 FROM t WHERE c = 1
`)
	eng := &fakeEngine{fam: famPostgres, fn: func(sql string) (*description, error) {
		switch {
		case strings.Contains(sql, "SELECT a, b"):
			return &description{colsKnown: true, cols: []column{int64Col("a", notNull, origin{}),
				{name: "renamed", typ: sqlType{name: "int4", class: clInt, bits: 32, scale: -1}}}}, nil
		case strings.Contains(sql, "SELECT a FROM t WHERE c"):
			return &description{note: "result columns not checked: why"}, nil
		case strings.Contains(sql, "SELECT b FROM"):
			return &description{colsKnown: true, cols: []column{int64Col("b", notNull, origin{})}}, nil
		case strings.Contains(sql, "SELECT a FROM"):
			return &description{colsKnown: true}, nil // no column
		case strings.Contains(sql, "UPDATE"):
			return &description{paramsKnown: true, params: []sqlType{{name: "text", class: clString}, {name: "bool", class: clBool}}}, nil
		}
		return &description{}, nil
	}}
	findings, sum, err := run(context.Background(), eng, p, "f.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := messages(findings)
	for _, want := range []string{
		`f.yaml:6: warning: Renamed [base]: column 2 is "renamed" in the result but declared as "b": check the column order`,
		`f.yaml:6: warning: Renamed [base]: column b is int4 (integer) but declared string: the value scans as its text form`,
		`f.yaml:9: error: Short [base]: returns 0 columns () but declares 1 (a)`,
		`f.yaml:12: error: Params [base]: parameter :a ($1) is text on the server but bound from int64`,
		`f.yaml:15: warning: Unknown [base]: result columns not checked: why`,
		`f.yaml:12: warning: Params [base]: parameter :b ($2) is bool on the server but bound from string: the server parses the text`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if sum.Statements != 4 || sum.Errors+sum.Warnings != len(findings) {
		t.Errorf("summary %+v", sum)
	}

	// a placeholder count the engine disagrees with
	eng.fn = func(string) (*description, error) {
		return &description{paramsKnown: true, params: []sqlType{{name: "int8", class: clInt}}}, nil
	}
	findings, _, _ = run(context.Background(), eng, p, "f.yaml")
	if got := messages(findings); !strings.Contains(got, "Params [base]: has 1 placeholders but binds 2 values") {
		t.Errorf("placeholder count: %s", got)
	}

	// a broken connection aborts the check; a statement the database rejects is a finding
	eng.fn = func(string) (*description, error) { return nil, errors.New("connection reset") }
	if _, _, err := run(context.Background(), eng, p, "f.yaml"); err == nil || !strings.Contains(err.Error(), "f.yaml: statement Renamed: connection reset") {
		t.Errorf("broken connection: %v", err)
	}
	eng.fn = func(string) (*description, error) { return nil, &errSQL{errors.New("syntax error\nLINE 1: ...")} }
	findings, sum, _ = run(context.Background(), eng, p, "f.yaml")
	if len(findings) != 4 || findings[0].Message != "does not prepare: syntax error" || sum.Errors != 4 {
		t.Errorf("rejected statements: %s", messages(findings))
	}
}

func TestCheckerComposition(t *testing.T) {
	t.Parallel()
	p := mustPlan(t, `package: p
dialect: sqlite
statements:
  - name: Pick
    kind: subquery
    sql: SELECT id FROM t
  - name: Outer
    kind: many
    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query)
  - name: Lonely
    kind: many
    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query)
`)
	// no composition works: a warning naming what was tried (Lonely can compose Pick and Outer(Pick))
	eng := &fakeEngine{fam: famSQLite, fn: func(sql string) (*description, error) {
		if strings.Contains(sql, "IN (") {
			return nil, &errSQL{errors.New("no such column")}
		}
		return &description{}, nil
	}}
	findings, _, err := run(context.Background(), eng, p, "f.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := messages(findings)
	if !strings.Contains(got, "warning: Lonely [base]: does not prepare with any query of this configuration in its sqlgen.Query slots (tried Pick, Outer(Pick)): no such column") {
		t.Errorf("%s", got)
	}

	// a statement whose slot has no candidate is not verified
	p = mustPlan(t, `package: p
dialect: sqlite
statements:
  - name: Outer
    kind: many
    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query)
`)
	findings, sum, _ := run(context.Background(), eng, p, "f.yaml")
	if len(findings) != 1 || !strings.Contains(findings[0].Message, "not verified: no other statement") || findings[0].Variant != "" || sum.Warnings != 1 {
		t.Errorf("%s", messages(findings))
	}
}

func TestCheckerKeyset(t *testing.T) {
	t.Parallel()
	p := mustPlan(t, `package: p
dialect: postgres
statements:
  - name: Page
    kind: many
    args: struct
    sql: |
      SELECT a:int64, b:int64 FROM t
      WHERE :after:sqlgen.Seek
      ORDER BY :sort:sqlgen.Order(a, b)
`)
	tbl := func(c string) origin { return origin{table: "t", column: c} }
	desc := func(sql string) (*description, error) {
		return &description{colsKnown: true, cols: []column{int64Col("a", notNull, tbl("a")), int64Col("b", notNull, tbl("b"))}}, nil
	}
	for _, c := range []struct {
		keys    [][]string
		keysErr error
		want    string
	}{
		{keys: [][]string{{"a", "b"}, {"B"}}, want: ""},
		{keys: [][]string{{"x", "b"}, {"b", "a"}}, want: "warning: Page: the last sort column b (t.b) is unique only together with a"},
		{keys: [][]string{{"a"}, {"b", "x"}, {""}}, want: "error: Page: the last sort column b (t.b) is not unique"},
		{keysErr: errors.New("catalog gone"), want: "catalog gone"},
	} {
		eng := &fakeEngine{fam: famPostgres, fn: desc, keys: c.keys, keysErr: c.keysErr}
		findings, _, err := run(context.Background(), eng, p, "f.yaml")
		got := messages(findings)
		if err != nil {
			got = err.Error()
		}
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("keys %v: got %q, want %q", c.keys, got, c.want)
		}
	}

	// a base variant whose column count disagrees is reported once, and the keyset is not judged on it
	eng := &fakeEngine{fam: famPostgres, fn: func(string) (*description, error) {
		return &description{colsKnown: true, cols: []column{int64Col("a", notNull, tbl("a"))}}, nil
	}}
	findings, _, _ := run(context.Background(), eng, p, "f.yaml")
	if got := messages(findings); strings.Contains(got, "sort column") || !strings.Contains(got, "returns 1 columns (a) but declares 2 (a, b)\n") {
		t.Errorf("%s", got)
	}
}

func TestFindingFormat(t *testing.T) {
	t.Parallel()
	f := Finding{Severity: Error, File: "s.yaml", Line: 3, Statement: "S", Variant: "blocks A", Message: "m"}
	if got := f.String(); got != "s.yaml:3: error: S [blocks A]: m" {
		t.Errorf("%q", got)
	}
	f = Finding{Severity: Warning, File: "s.yaml", Statement: "S", Message: "m"}
	if got := f.String(); got != "s.yaml: warning: S: m" {
		t.Errorf("%q", got)
	}
	b, err := json.Marshal(Finding{Severity: Error, File: "s.yaml", Line: 3, Statement: "S", Message: "m"})
	if err != nil || string(b) != `{"severity":"error","file":"s.yaml","line":3,"statement":"S","message":"m"}` {
		t.Errorf("%s %v", b, err)
	}
	for in, want := range map[string]string{"": "", "base": "base +1 more", "base +1 more": "base +2 more", "x +y more": "x +y more +1 more"} {
		if got := addVariantCount(in); got != want {
			t.Errorf("addVariantCount(%q) = %q, want %q", in, got, want)
		}
	}
	// a repeated problem keeps the first variant and the higher severity
	c := &checker{file: "f", seen: map[string]int{}}
	st := &plan.Statement{Name: "S", Line: 2}
	c.add(Warning, st, &plan.Variant{Label: "base"}, "m")
	c.add(Error, st, &plan.Variant{Label: "blocks A", Line: 5}, "m")
	if len(c.findings) != 1 || c.findings[0].Severity != Error || c.findings[0].Variant != "base +1 more" || c.findings[0].Line != 2 {
		t.Errorf("%+v", c.findings)
	}
	if Severity(0).String() != "Severity(0)" {
		t.Error("the zero Severity")
	}
	if oneLine("a\nb") != "a" || severityOf(sevWarning) != Warning || severityOf(sevError) != Error {
		t.Error("helpers")
	}
	if !isSQLError(&errSQL{errors.New("x")}) || isSQLError(errors.New("x")) || errors.Unwrap(&errSQL{context.Canceled}) != context.Canceled {
		t.Error("errSQL")
	}
}

func TestCheckFailsToStart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if _, _, err := Check(ctx, "does-not-exist.yaml", "x"); err == nil {
		t.Error("missing configuration")
	}
	if _, err := open(ctx, "oracle", "x"); err == nil {
		t.Error("unknown dialect")
	}
	dir := t.TempDir()
	invalid, valid := filepath.Join(dir, "invalid.yaml"), filepath.Join(dir, "valid.yaml")
	_ = os.WriteFile(invalid, []byte("package: p\n"), 0o644)
	_ = os.WriteFile(valid, []byte("package: p\ndialect: sqlite\nstatements:\n  - name: S\n    kind: exec\n    sql: DELETE FROM t\n"), 0o644)
	if _, _, err := Check(ctx, invalid, "x"); err == nil || !strings.Contains(err.Error(), "dialect is required") {
		t.Errorf("invalid configuration: %v", err)
	}
	if _, _, err := Check(ctx, valid, filepath.Join(dir, "no", "db")); err == nil {
		t.Error("unreachable database")
	}
}
