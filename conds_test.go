package sqlgen_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
)

// condsYAML builds a configuration with one statement, with the given statement SQL and conds (YAML text, indented under conds:).
func condsYAML(dialect, stmtSQL, conds string) string {
	return "package: cdb\nout: cdb_gen.go\ndialect: " + dialect + "\nstatements:\n" +
		"  - name: GetAccount\n    kind: one\n    result_type: Account\n    sql: |\n" + indent(stmtSQL, "      ") +
		"    conds:\n" + indent(conds, "      ")
}

func indent(s, pre string) string {
	var b strings.Builder
	for _, l := range strings.Split(strings.Trim(s, "\n"), "\n") {
		b.WriteString(pre + l + "\n")
	}
	return b.String()
}

const accountSQL = `
SELECT org_id:int64, id:int64, currency:string, balance_cents:int64, status:string
FROM accounts
WHERE org_id = :org_id:int64 AND id = :account_id:int64`

func TestCondsGenerate(t *testing.T) {
	conds := `
- name: Frozen
  doc: The account is frozen.
  sql: status = 'frozen'
- name: CanDebit
  sql: status = 'active' AND currency = :currency:string AND balance_cents >= :amount_cents:int64
- name: Window
  sql: |
    balance_cents >= :amount_cents:int64
      AND balance_cents <= 9223372036854775807 - :amount_cents
- name: Quoted
  sql: status <> '?' AND currency <> 'it''s :x' AND "status" <> :s:string
- name: Numbers
  sql: balance_cents * 1.5 > 10 AND id <> 2
- name: Fresh
  sql: updated_at >= :since:time.Time AND note IS DISTINCT FROM :note:*string`
	for _, dialect := range []string{"postgres", "cockroachdb", "mysql", "mariadb", "sqlite"} {
		t.Run(dialect, func(t *testing.T) {
			src, err := sqlgen.GenerateFromYAML([]byte(condsYAML(dialect, accountSQL, conds)))
			if err != nil {
				t.Fatal(err)
			}
			typeCheckGenerated(t, "conds_"+dialect, src)
			out := string(src)
			for _, want := range []string{
				"type GetAccountConds struct{ f *rt.RowFuture[Account] }",
				"func GetAccountWhere(f *runtime.RowFuture[Account]) GetAccountConds",
				"func (fut GetAccountConds) Frozen() runtime.PipelineCond {",
				`fut.f.CondOf(descGetAccount, "status = 'frozen'")`,
				"func (fut GetAccountConds) CanDebit(currency string, amountCents int64) runtime.PipelineCond {",
				`"status = 'active' AND currency = ? AND balance_cents >= ?", currency, amountCents)`,
				// a parameter used twice is one argument of the method and two of the call
				"func (fut GetAccountConds) Window(amountCents int64) runtime.PipelineCond {",
				"amountCents, amountCents)",
				"func (fut GetAccountConds) Fresh(since time.Time, note *string) runtime.PipelineCond {",
				"The account is frozen.",
			} {
				if !strings.Contains(out, want) {
					t.Errorf("generated code lacks %q", want)
				}
			}
			// the quote-heavy condition keeps its literal '?' and its '' escape, with one placeholder
			if !strings.Contains(out, `status <> '?' AND currency <> 'it''s :x' AND \"status\" <> ?`) {
				t.Errorf("generated code lacks the quoted condition")
			}
		})
	}
}

func TestCondsManyAndScalarStatements(t *testing.T) {
	const y = `package: cdb
out: cdb_gen.go
dialect: sqlite
statements:
  - name: ListOpen
    kind: many
    result_type: Ord
    sql: SELECT id:int64, limit_price_cents:int64 FROM orders WHERE symbol = :symbol:string
    conds:
      - name: PricedAtMost
        sql: limit_price_cents <= :max:int64
  - name: Collateral
    kind: one
    sql: SELECT collateral_cents:int64 FROM accounts WHERE id = :id:int64
    conds:
      - name: Covers
        sql: collateral_cents >= :required:int64
`
	src, err := sqlgen.GenerateFromYAML([]byte(y))
	if err != nil {
		t.Fatal(err)
	}
	typeCheckGenerated(t, "conds_many", src)
	for _, want := range []string{
		"func ListOpenWhere(f *runtime.SliceFuture[Ord]) ListOpenConds",
		"func CollateralWhere(f *runtime.RowFuture[int64]) CollateralConds",
		"at least one row and the SQL below holds for every row",
	} {
		if !strings.Contains(string(src), want) {
			t.Errorf("generated code lacks %q", want)
		}
	}
}

func TestCondsErrors(t *testing.T) {
	cases := []struct {
		name, dialect, stmt, conds, want string
	}{
		{"empty name", "sqlite", accountSQL, "- name: ''\n  sql: status = 'x'", "must be a Go identifier"},
		{"lower-case name", "sqlite", accountSQL, "- name: frozen\n  sql: status = 'x'", "exported Go identifier"},
		{"invalid name", "sqlite", accountSQL, "- name: Fro-zen\n  sql: status = 'x'", "must be a Go identifier"},
		{"reserved name", "sqlite", accountSQL, "- name: Found\n  sql: status = 'x'", "used by the futures and conditions"},
		{"reserved And", "sqlite", accountSQL, "- name: And\n  sql: status = 'x'", "used by the futures and conditions"},
		{"duplicate name", "sqlite", accountSQL, "- name: A\n  sql: status = 'x'\n- name: A\n  sql: status = 'y'", "declared twice"},
		{"empty sql", "sqlite", accountSQL, "- name: A\n  sql: ''", "sql is empty"},
		{"statement parameter", "sqlite", accountSQL, "- name: A\n  sql: org_id = :org_id", "a parameter of the statement"},
		{"statement parameter typed", "sqlite", accountSQL, "- name: A\n  sql: org_id = :org_id:int64", "has the name of a parameter of the statement"},
		{"untyped", "sqlite", accountSQL, "- name: A\n  sql: status = :s", "has no type"},
		{"slice parameter", "sqlite", accountSQL, "- name: A\n  sql: status IN (:s:[]string)", "not a plain scalar"},
		{"arg parameter", "sqlite", accountSQL, "- name: A\n  sql: balance_cents = :n:Arg[int64]", "Arg"},
		{"query parameter", "sqlite", accountSQL, "- name: A\n  sql: id IN (:q:sqlgen.Query)", "not a plain scalar"},
		{"optional block", "sqlite", accountSQL, "- name: A\n  sql: \"status = 'x' {?F: AND id = :i:int64}\"", "optional block"},
		{"stray question mark", "sqlite", accountSQL, "- name: A\n  sql: status = ?", "literal placeholder"},
		{"jsonb question operator", "postgres", accountSQL, "- name: A\n  sql: doc ? 'k'", "'?'"},
		{"question mark in a comment", "sqlite", accountSQL, "- name: A\n  sql: \"status = 'x' -- why?\"", "comment is not allowed"},
		{"block comment", "sqlite", accountSQL, "- name: A\n  sql: status = 'x' /* hi */", "comment is not allowed"},
		{"positional dollar", "postgres", accountSQL, "- name: A\n  sql: status = $1", "positional parameter"},
		{"positional dollar after a dollar-quoted string", "postgres", accountSQL, "- name: A\n  sql: status <> $tag$it's; (ok$tag$ AND currency <> $1", "positional parameter"},
		{"semicolon", "sqlite", accountSQL, "- name: A\n  sql: status = 'x'; DELETE FROM accounts", "semicolon"},
		{"unclosed paren", "sqlite", accountSQL, "- name: A\n  sql: (status = 'x'", "not closed"},
		{"extra paren", "sqlite", accountSQL, "- name: A\n  sql: status = 'x') OR (1=1", "closing parenthesis"},
		{"unclosed quote", "sqlite", accountSQL, "- name: A\n  sql: status = 'x", "quote"},
		{"top-level select", "sqlite", accountSQL, "- name: A\n  sql: 1=1 UNION SELECT 1", "UNION"},
		{"top-level order by", "sqlite", accountSQL, "- name: A\n  sql: status = 'x' ORDER BY id", "ORDER"},
		{"top-level from", "sqlite", accountSQL, "- name: A\n  sql: status = 'x' FROM accounts", "FROM"},
		{"unclosed dollar quote", "postgres", accountSQL, "- name: A\n  sql: status = $$x", "dollar-quoted"},
		{"question mark in a dollar quote", "postgres", accountSQL, "- name: A\n  sql: status = $q$?$q$", "runtime would read differently"},
		{"aggregate on a plain select", "sqlite", accountSQL, "- name: A\n  sql: COUNT(*) > 1", "the statement does not aggregate"},
		{"filtered aggregate on a plain select", "postgres", accountSQL, "- name: A\n  sql: SUM(id) FILTER (WHERE id > 0) > 1", "the statement does not aggregate"},
		{"aggregate inside a window function", "postgres", accountSQL, "- name: A\n  sql: SUM(COUNT(*)) OVER () > 1", "the statement does not aggregate"},
		{"a parameter named like a clause", "sqlite", "SELECT id:int64 FROM accounts WHERE id >= :having:int64 AND id <> :having", "- name: A\n  sql: COUNT(*) > 1", "the statement does not aggregate"},
		{"a clause word in a dollar-quoted string", "postgres", "SELECT id:int64 FROM accounts WHERE currency = $q$ having $q$", "- name: A\n  sql: COUNT(*) > 1", "the statement does not aggregate"},
		{"an aggregate in a comment of the select list", "sqlite", "SELECT id:int64, org_id /* count(id) */ + 0 AS n:int64 FROM accounts", "- name: A\n  sql: COUNT(*) > 1", "the statement does not aggregate"},
		{"a comment before OVER", "postgres", "SELECT COUNT(*) /* all */ OVER () AS n:int64 FROM accounts", "- name: A\n  sql: COUNT(*) > 1", "the statement does not aggregate"},
		{"a comment before a subquery", "postgres", "SELECT ( /* all */ SELECT COUNT(*) FROM accounts) AS n:int64 FROM accounts", "- name: A\n  sql: COUNT(*) > 1", "the statement does not aggregate"},
		{"two expressions", "sqlite", accountSQL, "- name: A\n  sql: id > 0, 1", "comma"},
		{"trailing operator", "sqlite", accountSQL, "- name: A\n  sql: id > 0 AND", "not complete"},
		{"leading operator", "sqlite", accountSQL, "- name: A\n  sql: OR id > 0", "starts with OR"},
		{"stray then", "sqlite", accountSQL, "- name: A\n  sql: id > 0 THEN 1 ELSE 0", "has no CASE"},
		{"open case", "sqlite", accountSQL, "- name: A\n  sql: CASE WHEN id > 0 THEN 1", "has no END"},
		{"escaped quote left open", "mysql", accountSQL, "- name: A\n  sql: status = '\\'", "quote is not closed"},
		{"dollars on mysql", "mysql", accountSQL, "- name: A\n  sql: status = $$a$$", "'$' outside"},
		{"dollars after a name", "postgres", accountSQL, "- name: A\n  sql: a$$ = 1", "'$' outside"},
		{"double dash on mysql", "mysql", accountSQL, "- name: A\n  sql: id --:m:int64 > 0", "comment"},
		{"sqlite dollar name", "sqlite", accountSQL, "- name: A\n  sql: id > $floor", "'$' outside"},
		{"sqlite at name", "sqlite", accountSQL, "- name: A\n  sql: id > @floor", "'@name'"},
		{"open bracket", "sqlite", accountSQL, "- name: A\n  sql: '[id > 0'", "not closed"},
		{"stray bracket", "postgres", accountSQL, "- name: A\n  sql: id > 0]", "bracket"},
		{"control character", "sqlite", accountSQL, "- name: A\n  sql: \"id > 0\\u0000\"", "control character"},
		{"byte order mark in doc", "sqlite", accountSQL, "- name: A\n  doc: \"\\uFEFF\"\n  sql: id > 0", "control character"},
		{"unknown package", "sqlite", accountSQL, "- name: A\n  sql: id > :o:foo.Bar", "cond \"A\""},
		{"number is not boolean", "sqlite", accountSQL, "- name: A\n  sql: '1'", "not a boolean"},
		{"string is not boolean", "sqlite", accountSQL, "- name: A\n  sql: \"'yes'\"", "not a boolean"},
		{"output alias", "sqlite", "SELECT id:int64, SUM(qty) AS total:int64 FROM t WHERE id = :id:int64 GROUP BY id", "- name: A\n  sql: total > 5", "output alias"},
		{"block column", "sqlite", "SELECT id:int64 {?WithNote:, note:string} FROM t WHERE id = :id:int64", "- name: A\n  sql: note = 'x'", "optional block"},
		{"unknown key", "sqlite", accountSQL, "- name: A\n  sql: status = 'x'\n  args: x", "args"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := sqlgen.GenerateFromYAML([]byte(condsYAML(c.dialect, c.stmt, c.conds)))
			if err == nil {
				t.Fatalf("expected an error containing %q", c.want)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %q does not contain %q", err, c.want)
			}
			if !strings.Contains(err.Error(), "GetAccount") && c.name != "unknown key" {
				t.Errorf("error %q does not name the statement", err)
			}
		})
	}
}

func TestCondsOnStatementsWithoutAColumnList(t *testing.T) {
	cases := []struct{ name, stmt, kind, want string }{
		{"exec", "UPDATE accounts SET status = :s:string WHERE id = :id:int64", "exec", "need kind"},
		{"subquery", "SELECT id FROM accounts WHERE org_id = :o:int64", "subquery", "need kind"},
		{"distinct", "SELECT DISTINCT id:int64 FROM accounts WHERE org_id = :o:int64", "one", "no output column list"},
		{"union", "SELECT id:int64 FROM a UNION SELECT id FROM b", "many", "no output column list"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			y := "package: cdb\nout: cdb_gen.go\ndialect: sqlite\nstatements:\n  - name: S\n    kind: " + c.kind + "\n    sql: " + c.stmt + "\n    conds:\n      - name: A\n        sql: id > 0\n"
			_, err := sqlgen.GenerateFromYAML([]byte(y))
			if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "statement S") {
				t.Fatalf("got %v, want an error containing %q", err, c.want)
			}
		})
	}
}

func TestCondsNameCollisions(t *testing.T) {
	const y = `package: cdb
out: cdb_gen.go
dialect: sqlite
statements:
  - name: GetAccount
    kind: one
    result_type: GetAccountConds
    sql: SELECT id:int64 FROM accounts WHERE id = :id:int64
    conds:
      - name: A
        sql: id > 0
`
	_, err := sqlgen.GenerateFromYAML([]byte(y))
	if err == nil || !strings.Contains(err.Error(), "collides with a name generated") {
		t.Fatalf("got %v, want a collision with the generated GetAccountConds", err)
	}
}

// A parameter of a condition that is spelled like a name the generated method uses is renamed, not a compile error.
func TestCondsParameterNamesDoNotShadow(t *testing.T) {
	const conds = `
- name: A
  sql: balance_cents >= :fut:int64 AND id <> :descGetAccount:int64 AND org_id <> :runtime:int64`
	src, err := sqlgen.GenerateFromYAML([]byte(condsYAML("sqlite", accountSQL, conds)))
	if err != nil {
		t.Fatal(err)
	}
	typeCheckGenerated(t, "conds_shadow", src)
}

// A configuration error names the file, the statement and the cond.
func TestCondsErrorsNameTheFile(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "ledger.yaml")
	y := condsYAML("sqlite", accountSQL, "- name: Bad\n  sql: org_id = :org_id")
	if err := os.WriteFile(cfg, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	err := sqlgen.GenerateFromYAMLFile(cfg, "")
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{cfg, "statement GetAccount", `cond "Bad"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

// The checks of a condition's text read SQL, not the names and types of its parameters, its string
// literals or its qualified and quoted identifiers. One configuration per dialect holds the accepted texts.
func TestCondsAcceptedText(t *testing.T) {
	const aliased = `
SELECT a.status AS status, MAX(a.currency) AS active, a.balance_cents AS amount, a.id:int64
FROM accounts a
GROUP BY a.status, a.balance_cents, a.id`
	typed := strings.NewReplacer("a.status AS status", "a.status AS status:string", "MAX(a.currency) AS active",
		"MAX(a.currency) AS active:string", "a.balance_cents AS amount", "a.balance_cents AS amount:int64").Replace(aliased)
	common := []string{
		"a.status = :limit:string",
		"a.status = 'active' AND MAX(a.currency) <> 'amount'",
		"a.balance_cents >= :amount_min:int64 AND a.id <> :from:int64 AND a.id <> :offset:int64 AND a.id <> :order:int64",
		"status = :time:time.Time OR a.balance_cents > 0",
		"CASE WHEN a.id > 0 THEN 1 ELSE 0 END = 1",
		"SUM(a.balance_cents) >= :min:int64",
		"a.status IS NOT DISTINCT FROM 'x' AND a.status IS NOT NULL",
		"a.id <> :desc_get_account:int64 AND a.id <> :desc_get_account_param:int64",
		"a.id IN (1, 2) AND a.status <> '--;)$x@'",
		":enabled:bool AND a.id > 0",
	}
	perDialect := map[string][]string{
		"postgres": {"percentile_cont(0.5) WITHIN GROUP (ORDER BY a.balance_cents) > 0", "a.id = ANY(ARRAY[1, 2]) AND ARRAY[1, 2] IS NOT NULL",
			"a.status <> $t$it's -- fine$t$", `"status"`},
		"mysql":  {"a.`order` > 0 OR a.order > 0", "a.status <> 'it''s'", "a.status <> \"limit\""},
		"sqlite": {"a.[order] > 0 OR [a].[group] > 0", "a.offset > 0"},
	}
	for dialect, own := range perDialect {
		var conds strings.Builder
		for i, sql := range append(own, common...) {
			fmt.Fprintf(&conds, "- name: C%d\n  sql: |-\n    %s\n", i, sql)
		}
		src, err := sqlgen.GenerateFromYAML([]byte(condsYAML(dialect, typed, conds.String())))
		if err != nil {
			t.Fatalf("%s: %v", dialect, err)
		}
		// Type-checked once: the pair of parameters named like the statement's descriptor is in every dialect.
		if dialect == "postgres" {
			typeCheckGenerated(t, "conds_text_"+dialect, src)
		}
	}
	// An aggregate in a subquery or as a window function leaves the rows alone.
	if _, err := sqlgen.GenerateFromYAML([]byte(condsYAML("sqlite", accountSQL, `
- name: Many
  sql: (SELECT COUNT(*) FROM accounts) > 1 AND COUNT(*) OVER () > 0 AND max(id, org_id) > 0
- name: Filtered
  sql: SUM(id) FILTER (WHERE id > 0) OVER () > 0`))); err != nil {
		t.Fatal(err)
	}
}
