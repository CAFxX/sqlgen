package gen

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/plan"
)

// placeholderCount counts the placeholders of a rendered statement: the highest $N, or the '?' outside
// string literals.
func placeholderCount(sql string, dollar bool) int {
	if dollar {
		n := 0
		for _, m := range regexp.MustCompile(`\$(\d+)`).FindAllStringSubmatch(sql, -1) {
			v, _ := strconv.Atoi(m[1])
			n = max(n, v)
		}
		return n
	}
	n, inStr := 0, false
	for _, c := range sql {
		switch {
		case c == '\'':
			inStr = !inStr
		case c == '?' && !inStr:
			n++
		}
	}
	return n
}

// Every render of every repository configuration binds exactly one value per placeholder: the plan's
// argument list mirrors the generated expand functions.
func TestPlanArgsMatchPlaceholdersInEveryRepoConfig(t *testing.T) {
	t.Parallel()
	var files []string
	for _, g := range []string{"../../examples/*/sqlgen.yaml", "../../internal/integration/*/sqlgen.yaml", "../../internal/integration/xpkg/*/sqlgen.yaml",
		"../../internal/*/testdata/*/sqlgen.yaml"} {
		m, _ := filepath.Glob(g)
		files = append(files, m...)
	}
	if len(files) < 20 {
		t.Fatalf("found only %d configurations", len(files))
	}
	for _, f := range files {
		t.Run(strings.TrimPrefix(f, "../../"), func(t *testing.T) {
			t.Parallel()
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			p, err := plan.FromYAML("", data)
			if err != nil {
				t.Fatalf("%s: %v", f, err)
			}
			dollar := p.Dialect == "postgres" || p.Dialect == "cockroachdb"
			for _, st := range p.Statements {
				if st.Line == 0 || len(st.Variants) == 0 || st.Variants[0].Label != "base" {
					t.Errorf("%s: %s: line %d, %d variants", f, st.Name, st.Line, len(st.Variants))
				}
				for _, v := range st.Variants {
					for _, r := range v.Renders {
						if got := placeholderCount(r.SQL, dollar); got != len(r.Args) {
							t.Errorf("%s: %s [%s]: %d placeholders, %d args\n%s", f, st.Name, v.Label, got, len(r.Args), r.SQL)
						}
					}
				}
			}
		})
	}
}

const planTestYAML = `package: p
dialect: postgres
statements:
  - name: Sub
    kind: subquery
    sql: SELECT id FROM t WHERE grp = :g:int64

  - name: Many
    kind: many
    sql: |
      SELECT id:int64, name:string, score:int64
        {?A: , x AS ax:int64 }
      FROM t
      WHERE id IN (:ids:[]int64)
        {?A: AND a = :av:string }
        {?B: AND b = :bv:int64 }
        {?C: AND c = 1 }
        {?D: AND d = 1 }
        {?E: AND e IN (:es:[]string) }
        AND :after:sqlgen.Seek
      ORDER BY :sort:sqlgen.Order(score, id)

  - name: Ins
    kind: exec
    sql: INSERT INTO t (id, name) VALUES :rows:[]Row(ID:int64, Name:string)

  - name: Outer
    kind: many
    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query)

  - name: Outer2
    kind: many
    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query) AND grp IN (:q2:sqlgen.Query)
`

// A statement's doc: is documentation of the generated methods only: the plan sqlgen-verify checks has the
// same statements, lines, columns and variants with or without it.
func TestPlanIgnoresStatementDoc(t *testing.T) {
	t.Parallel()
	const yml = "package: p\ndialect: postgres\nstatements:\n  - name: S\n%s    kind: many\n    sql: SELECT id:int64 FROM t WHERE id = :id:int64\n"
	with, err := planFromYAML("", []byte(fmt.Sprintf(yml, "    doc: |\n      S lists ids.\n\n      More text.\n")))
	if err != nil {
		t.Fatal(err)
	}
	without, err := planFromYAML("", []byte(fmt.Sprintf(yml, "")))
	if err != nil {
		t.Fatal(err)
	}
	// the statement's line is the one of its name: key, which the doc: lines below do not move
	if a, b := with.Statements[0], without.Statements[0]; a.Name != b.Name || a.Line != b.Line || len(a.Variants) != len(b.Variants) || len(a.Columns) != len(b.Columns) {
		t.Fatalf("with doc %+v, without %+v", a, b)
	}
}

func TestPlanVariantsAndBounds(t *testing.T) {
	t.Parallel()
	p, err := planFromYAML("", []byte(planTestYAML))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]plan.Statement{}
	for _, st := range p.Statements {
		byName[st.Name] = st
	}
	many := byName["Many"]
	if many.Line != 8 || !many.Seek || len(many.Order) != 2 || many.Order[0] != 2 || many.Columns[3].Block != "A" || many.Columns[1].Expr != "name" {
		t.Fatalf("Many: %+v", many)
	}
	labels := map[string]plan.Variant{}
	for _, v := range many.Variants {
		labels[v.Label] = v
	}
	// five blocks: each alone, all, all but one (2n+1 = 11 besides the base); the projections (the sort
	// columns join every mask, so "columns name" and "columns score" render like the base and "columns id");
	// the sorts (the zero order is every column ascending, which a one-term sort on the first column and the all-ASC
	// one render like); four cursors (the zero order's is the all-ASC one's); one of everything
	want := []string{
		"base", "blocks A", "blocks E", "blocks A+B+C+D+E", "blocks B+C+D+E", "blocks A+B+C+D",
		"columns id",
		"order id ASC", "order score DESC, id DESC", "order score ASC, id DESC",
		"seek", "order id ASC; seek", "order score DESC, id DESC; seek", "order score ASC, id DESC; seek",
		"blocks A+B+C+D+E; columns id; order score ASC, id DESC; seek",
	}
	for _, l := range want {
		if _, ok := labels[l]; !ok {
			t.Errorf("missing variant %q", l)
		}
	}
	if len(many.Variants) != 1+11+1+3+4+1 {
		t.Errorf("%d variants:\n%s", len(many.Variants), planDump(p))
	}
	if v := labels["blocks A"]; v.Line != 12 || len(v.Columns) != 4 {
		t.Errorf("blocks A: line %d, columns %v", v.Line, v.Columns)
	}
	// a projection keeps the sort columns: "columns id" also returns score
	if v := labels["columns id"]; len(v.Columns) != 2 || !strings.Contains(v.Renders[0].SQL, "SELECT id, score") {
		t.Errorf("columns id: %v", v.Columns)
	}
	seek := labels["order score ASC, id DESC; seek"].Renders[0]
	if !strings.Contains(seek.SQL, "$3") || len(seek.Args) != 4 || seek.Args[2].Name != "seek score" || seek.Args[3].GoType != "int64" {
		t.Errorf("seek render: %s %+v", seek.SQL, seek.Args)
	}
	if a := labels["blocks A"].Renders[0].Args; len(a) != 3 || a[0].Name != ":ids" || a[2].Name != ":av" {
		t.Errorf("blocks A args: %+v", a)
	}

	ins := byName["Ins"]
	r := ins.Variants[0].Renders[0]
	if len(ins.Variants) != 1 || len(r.Args) != 4 || r.Args[1].Name != ":rows.Name" || !strings.Contains(r.SQL, "($1, $2), ($3, $4)") {
		t.Errorf("Ins: %+v", ins.Variants)
	}

	// Outer: every other statement with a query constructor is a candidate, the subquery statement first;
	// Outer2 (a slot of its own) composes with its own first candidate inside
	outer := byName["Outer"].Variants[0]
	var composed []string
	for _, r := range outer.Renders {
		composed = append(composed, r.Composed[0])
	}
	if got := strings.Join(composed, " "); got != "Sub Many Outer2(Sub)" {
		t.Errorf("Outer candidates: %s", got)
	}
	if r := outer.Renders[0]; r.Args[0].Name != ":g" || !strings.Contains(r.SQL, "IN (SELECT id FROM t WHERE grp = $1)") {
		t.Errorf("Outer render: %s %+v", r.SQL, r.Args)
	}
	if r := byName["Outer2"].Variants[0].Renders[0]; len(r.Composed) != 2 || len(r.Args) != 2 {
		t.Errorf("Outer2 render: %+v", r)
	}
}

func TestPlanCandidateBoundsAndMissingCandidates(t *testing.T) {
	t.Parallel()
	y := "package: p\ndialect: sqlite\nstatements:\n  - name: Only\n    kind: many\n    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query)\n"
	for i := range planMaxCandidates + 2 {
		y += "  - name: S" + strconv.Itoa(i) + "\n    kind: subquery\n    sql: SELECT id FROM t\n"
	}
	p, err := planFromYAML("", []byte(y))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(p.Statements[0].Variants[0].Renders); n != planMaxCandidates {
		t.Errorf("%d candidates", n)
	}
	// a statement whose only candidate needs a candidate of its own that does not exist has none
	p, err = planFromYAML("", []byte("package: p\ndialect: sqlite\nstatements:\n"+
		"  - name: A\n    kind: many\n    sql: SELECT id:int64 FROM t WHERE id IN (:q:sqlgen.Query)\n"+
		"  - name: B\n    kind: subquery\n    sql: SELECT id FROM t WHERE id IN (:q:sqlgen.Query)\n"))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(p.Statements[0].Variants[0].Renders); n != 0 {
		t.Errorf("A: %d renders", n)
	}
	if _, err := planFromYAML("", []byte("package: p\n")); err == nil {
		t.Error("an invalid configuration has a plan")
	}
	if _, err := planFromYAML("", []byte("{")); err == nil {
		t.Error("invalid YAML has a plan")
	}
}

func TestStatementLines(t *testing.T) {
	t.Parallel()
	got := statementLines([]byte("package: p\nstatements:\n  - name: A\n    sql: SELECT 1\n  - sql: |\n      SELECT\n      2\n    name: B\n"))
	if got["A"] != (stmtLines{name: 3, sql: 4}) || got["B"] != (stmtLines{name: 8, sql: 6}) {
		t.Errorf("%+v", got)
	}
	if len(statementLines([]byte("{"))) != 0 || len(statementLines(nil)) != 0 {
		t.Error("lines of invalid YAML")
	}
	if variantLine(nil, 0, "", 0) != 0 {
		t.Error("variant line without a SQL line")
	}
}

// planDump formats a plan for tests and debugging.
func planDump(p *plan.Plan) string {
	var b bytes.Buffer
	for _, st := range p.Statements {
		fmt.Fprintf(&b, "%s (%s %s, line %d)\n", st.Name, st.Kind, st.Verb, st.Line)
		for _, v := range st.Variants {
			fmt.Fprintf(&b, "  %s [line %d, columns %v]\n", v.Label, v.Line, v.Columns)
			for _, r := range v.Renders {
				fmt.Fprintf(&b, "    %s %v %v\n", r.SQL, r.Args, r.Composed)
			}
		}
	}
	return b.String()
}

// The plan renders each condition as the statement sends it with the condition's column: the server prepares
// it against the statement's tables, and its arguments sit where the dialect puts them (after the statement's
// own under $N, before them under ? because the column is in the select list).
func TestPlanRendersEveryCondOfAStatement(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ dialect, want string }{
		{"postgres", "SELECT org_id, balance_cents , CASE WHEN (status = 'active' AND currency = $2 AND balance_cents >= $3) THEN 1 ELSE 0 END AS _sqlgen_wc1 FROM accounts WHERE org_id = $1"},
		{"sqlite", "SELECT org_id, balance_cents , CASE WHEN (status = 'active' AND currency = ? AND balance_cents >= ?) THEN 1 ELSE 0 END AS _sqlgen_wc1 FROM accounts WHERE org_id = ?"},
	} {
		y := "package: p\nout: p_gen.go\ndialect: " + c.dialect + `
statements:
  - name: GetAccount
    kind: one
    result_type: Account
    sql: |
      SELECT org_id:int64, balance_cents:int64 FROM accounts WHERE org_id = :org_id:int64
    conds:
      - name: CanDebit
        sql: status = 'active' AND currency = :currency:string AND balance_cents >= :amount:int64
`
		p, err := plan.FromYAML("", []byte(y))
		if err != nil {
			t.Fatal(err)
		}
		st := p.Statements[0]
		v := st.Variants[len(st.Variants)-1]
		if v.Label != "cond CanDebit" || v.Hidden != 1 || len(v.Renders) != 1 {
			t.Fatalf("%s: variants = %+v", c.dialect, st.Variants)
		}
		r := v.Renders[0]
		if strings.Join(strings.Fields(r.SQL), " ") != c.want {
			t.Errorf("%s: SQL\n got %s\nwant %s", c.dialect, r.SQL, c.want)
		}
		var names []string
		for _, a := range r.Args {
			names = append(names, a.Name)
		}
		want := ":org_id :currency :amount"
		if c.dialect == "sqlite" {
			want = ":currency :amount :org_id"
		}
		if got := strings.Join(names, " "); got != want {
			t.Errorf("%s: args %q, want %q", c.dialect, got, want)
		}
	}
}
