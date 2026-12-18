package gen

import (
	"slices"
	"strings"
	"testing"
)

// The keyset predicate (sqlgen.Seek) is a WHERE condition: it writes each sqlgen.Order column as the expression of
// the output column it names, because a WHERE clause cannot read an output alias and cannot tell two joined
// columns of one name apart. ORDER BY keeps the output name, except for an unaliased qualified column.
func TestSeekExprsAndOrderSQL(t *testing.T) {
	t.Parallel()
	const tail = " WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(%s) LIMIT :N:int64"
	l := func(s ...string) []string { return s }
	cases := []struct {
		name, sql string
		order     string // the sqlgen.Order list
		seek      []string
		orderSQL  []string
		err       string
	}{
		{"an alias of a qualified column",
			"SELECT p.price AS price_minor:int64, l.id AS listing_id:int64 FROM listings l JOIN prices p ON p.id = l.id", "price_minor, listing_id",
			l("p.price", "l.id"), l("price_minor", "listing_id"), ""},
		{"an alias that is a real column name of both tables",
			"SELECT a.id AS id:int64 FROM a JOIN b ON b.a_id = a.id", "id",
			l("a.id"), l("id"), ""},
		{"an unaliased qualified column: ORDER BY qualifies it too",
			"SELECT a.grp:int64, b.id:int64 FROM a JOIN b ON b.a_id = a.id", "grp, id",
			l("a.grp", "b.id"), l("a.grp", "b.id"), ""},
		{"the expression written out",
			"SELECT b.score:int64, b.id:int64 FROM a JOIN b ON b.a_id = a.id", "b.score, b.id",
			l("b.score", "b.id"), l("b.score", "b.id"), ""},
		{"a plain column of one table stays as it is",
			"SELECT score:int64, id:int64 FROM t", "score, id",
			l("score", "id"), l("score", "id"), ""},
		{"an alias of an expression is parenthesized",
			"SELECT (b.score * 10 + a.grp) AS rnk:int64, COALESCE(a.label, 'z') AS lbl:string, b.id AS id:int64 FROM a JOIN b ON b.a_id = a.id", "lbl, rnk, id",
			l("(COALESCE(a.label, 'z'))", "(b.score * 10 + a.grp)", "b.id"), l("lbl", "rnk", "id"), ""},
		{"a function call alias",
			"SELECT lower(t.name) AS n:string, t.id:int64 FROM t", "n, id",
			l("(lower(t.name))", "t.id"), l("n", "t.id"), ""},
		{"AS with any white space", "SELECT lower(t.v)\tAS  lv:string, t.id:int64 FROM t", "lv, id",
			l("(lower(t.v))", "t.id"), l("lv", "t.id"), ""},
		{"AS after a line break", "SELECT lower(t.v)\nAS\nlv:string, t.id:int64 FROM t", "lv, id",
			l("(lower(t.v))", "t.id"), l("lv", "t.id"), ""},
		{"a cast", "SELECT t.v::bigint AS v:int64, t.id:int64 FROM t", "v, id",
			l("(t.v::bigint)", "t.id"), l("v", "t.id"), ""},
		{"a string literal that looks like SQL",
			"SELECT 'a) AS x' || t.k AS k:string, t.id:int64 FROM t", "k, id",
			l("('a) AS x' || t.k)", "t.id"), l("k", "t.id"), ""},
		{"an alias without AS", "SELECT t.v v:int64, t.id:int64 FROM t", "v, id",
			l("t.v", "t.id"), l("v", "t.id"), ""},
		// What cannot be repeated in WHERE fails on every engine. Writing the alias instead is not sound: PostgreSQL,
		// CockroachDB, MySQL, MariaDB and TiDB do not read an output alias in WHERE, and SQLite reads it only when no
		// table in FROM has a column of that name; when one has (H17: "abs(n - :x) AS n" over a table with n), the
		// predicate compares that column while ORDER BY sorts by the alias, and every page after the first repeats.
		{"an alias of an expression with a parameter",
			"SELECT COALESCE(t.a, :D:int64) AS v:int64, t.id:int64 FROM t", "v, id",
			nil, nil, `sqlgen.Order column "v"`},
		{"an alias of an expression with an optional block",
			"SELECT t.a {?X: + :D:int64} AS v:int64, t.id:int64 FROM t", "v, id",
			nil, nil, `sqlgen.Order column "v"`},
		{"an alias of a parameterized expression that shadows a table column",
			"SELECT id:int64, abs(n - :x:int64) AS n:int64 FROM zk", "n, id",
			nil, nil, `sqlgen.Order column "n"`},
		{"a shadowing alias that is not the first sort column",
			"SELECT id:int64, g:int64, abs(n - :x:int64) AS n:int64 FROM zk", "g, n, id",
			nil, nil, `sqlgen.Order column "n"`},
		{"an alias of an expression with several parameters",
			"SELECT t.id:int64, (t.a * :m:int64 + :k:int64) AS score:int64 FROM t", "score, id",
			nil, nil, `sqlgen.Order column "score"`},
		{"an alias of a parameterized expression named like a column of a joined table",
			"SELECT b.id:int64, abs(b.score - :x:int64) AS grp:int64 FROM b JOIN a ON a.id = b.a_id", "grp, id",
			nil, nil, `sqlgen.Order column "grp"`},
	}
	for _, c := range cases {
		for _, family := range []string{"postgres", "cockroachdb", "mysql", "mariadb", "sqlite"} {
			t.Run(c.name+"/"+family, func(t *testing.T) {
				t.Parallel()
				sql := c.sql + strings.Replace(tail, "%s", c.order, 1)
				cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql}, stmtDialect{known: true, style: engineStyle[family], family: family})
				if c.err != "" {
					if err == nil || !strings.Contains(err.Error(), c.err) {
						t.Fatalf("err = %v, want one with %q", err, c.err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(cs.SeekExprs, c.seek) || !slices.Equal(cs.OrderSQL, c.orderSQL) {
					t.Errorf("got seek %q order %q\nwant seek %q order %q", cs.SeekExprs, cs.OrderSQL, c.seek, c.orderSQL)
				}
				d := blockDescriptor(cs, &cs.Root, true)
				var names []string
				for _, oc := range cs.OrderCols {
					names = append(names, oc.RawRef)
				}
				if !slices.Equal(d.OrderCols, names) {
					t.Errorf("OrderCols = %q, want the names as listed %q", d.OrderCols, names)
				}
			})
		}
	}
	// without Seek nothing is repeated, so an alias of a parameterized expression is fine
	sql := "SELECT COALESCE(t.a, :D:int64) AS v:int64, t.id:int64 FROM t ORDER BY :Sort:sqlgen.Order(v, id)"
	if _, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql}, stmtDialect{known: true, style: engineStyle["postgres"], family: "postgres"}); err != nil {
		t.Errorf("an Order without Seek: %v", err)
	}
	// a compound statement keeps output names in ORDER BY
	sql = "SELECT a.grp:int64, a.id:int64 FROM a UNION ALL SELECT b.grp, b.id FROM b ORDER BY :Sort:sqlgen.Order(grp, id)"
	cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql}, stmtDialect{known: true, style: engineStyle["postgres"], family: "postgres"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cs.OrderSQL, []string{"grp", "id"}) {
		t.Errorf("a UNION's ORDER BY = %q, want the output names", cs.OrderSQL)
	}
}

func TestParenthesizeSeekExpr(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"id":                     "id",
		"t.id":                   "t.id",
		`t."my col"`:             `t."my col"`,
		`s.t.id`:                 "s.t.id",
		"(t.id)":                 "t.id",
		"((t.id))":               "t.id",
		"a + b":                  "(a + b)",
		"(a) + (b)":              "((a) + (b))",
		"(a + b)":                "(a + b)",
		"f(x)":                   "(f(x))",
		"x::int":                 "(x::int)",
		"'a.b'":                  "('a.b')",
		"a -- c":                 "(a -- c\n)", // unreadable text is kept whole, its line comment ended
		"t.id DESC":              "(t.id DESC)",
		"CASE WHEN a THEN 1 END": "(CASE WHEN a THEN 1 END)",
	} {
		if got := parenthesizeSeekExpr(lexerFor("postgres"), in); got != want {
			t.Errorf("parenthesizeSeekExpr(%q) = %q, want %q", in, got, want)
		}
	}
}
