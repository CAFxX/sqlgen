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
	const noRepeat = " is the alias of an expression the generator cannot repeat in the keyset predicate"
	const noMatch = " does not match any unconditional SELECT output column"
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
			nil, nil, `sqlgen.Order column "v"` + noRepeat},
		{"an alias of an expression with an optional block",
			"SELECT t.a {?X: + :D:int64} AS v:int64, t.id:int64 FROM t", "v, id",
			nil, nil, `sqlgen.Order column "v"` + noRepeat},
		{"an alias of a parameterized expression that shadows a table column",
			"SELECT id:int64, abs(n - :x:int64) AS n:int64 FROM zk", "n, id",
			nil, nil, `sqlgen.Order column "n"` + noRepeat},
		{"a shadowing alias that is not the first sort column",
			"SELECT id:int64, g:int64, abs(n - :x:int64) AS n:int64 FROM zk", "g, n, id",
			nil, nil, `sqlgen.Order column "n"` + noRepeat},
		{"an alias of an expression with several parameters",
			"SELECT t.id:int64, (t.a * :m:int64 + :k:int64) AS score:int64 FROM t", "score, id",
			nil, nil, `sqlgen.Order column "score"` + noRepeat},
		{"an alias of a parameterized expression named like a column of a joined table",
			"SELECT b.id:int64, abs(b.score - :x:int64) AS grp:int64 FROM b JOIN a ON a.id = b.a_id", "grp, id",
			nil, nil, `sqlgen.Order column "grp"` + noRepeat},
		// A qualified name must be the expression of a column: matching it by its last part would bind the cursor to
		// another column than the one ORDER BY and the predicate compare (b.score is the table column, the row's
		// Score is the alias), and an output name equal to another column's expression is ambiguous.
		{"a qualified name that is only the alias of another expression",
			"SELECT b.id:int64, abs(b.score - :x:int64) AS score:int64 FROM b JOIN a ON a.id = b.a_id", "b.score, b.id",
			nil, nil, `sqlgen.Order column "b.score"` + noMatch},
		{"a qualified name that is only the alias of a constant expression",
			"SELECT b.id:int64, abs(b.score - 2) AS score:int64 FROM b JOIN a ON a.id = b.a_id", "b.score, b.id",
			nil, nil, `sqlgen.Order column "b.score"` + noMatch},
		{"a qualified name of another table's column of the same name",
			"SELECT b.grp:int64, b.id:int64 FROM b JOIN a ON a.id = b.a_id", "a.grp, b.id",
			nil, nil, `sqlgen.Order column "a.grp"` + noMatch},
		{"a qualified name of an unqualified column: the error names the output name",
			"SELECT n:int64, id:int64 FROM t", "t.n, id",
			nil, nil, `sqlgen.Order column "t.n"` + noMatch + " (a qualified name must be the expression of a" +
				" selected column; to sort by the output column n, write n)"},
		{"an output name wins over the expression of another column, as in ORDER BY",
			"SELECT x AS y:int64, (x + 1) AS x:int64, id:int64 FROM t", "x, id",
			l("(x + 1)", "id"), l("x", "id"), ""},
		{"an output name wins over a qualified column's expression",
			"SELECT COALESCE(t.n, 0) AS n:int64, t.n AS raw:int64, t.id:int64 FROM t", "n, id",
			l("(COALESCE(t.n, 0))", "t.id"), l("n", "t.id"), ""},
		{"the output name of a conditional column, which ORDER BY sorts by when it is selected",
			"SELECT n AS m:int64, id:int64 {?F:, (n + 1) AS n:int64} FROM t", "n, id",
			nil, nil, `is the output name of the conditional column N`},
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

// The keyset predicate filters the rows the statement's own ORDER BY sorts, so it belongs to the outermost SELECT
// of a statement that is not a UNION / INTERSECT / EXCEPT: inside a derived table it compares the inner table's
// columns, not the sorted output (an alias of the outer level is a table column there, bug H17 again), and in one
// arm of a compound statement the other arms come back on every page.
func TestSeekPlacement(t *testing.T) {
	t.Parallel()
	const (
		order    = " ORDER BY :sort:sqlgen.Order(n, id) LIMIT :lim:int64"
		notOuter = "sqlgen.Seek must be a condition of the outermost SELECT"
		compound = "sqlgen.Seek cannot page a UNION, INTERSECT or EXCEPT"
	)
	cases := []struct{ name, sql, err string }{
		{"in the WHERE of the statement",
			"SELECT id:int64, n:int64 FROM t WHERE :after:sqlgen.Seek" + order, ""},
		{"in an optional block",
			"SELECT id:int64, n:int64 FROM t WHERE TRUE {?F: AND :after:sqlgen.Seek}" + order, ""},
		{"in the HAVING of the statement",
			"SELECT id:int64, SUM(v) AS n:int64 FROM t GROUP BY id HAVING :after:sqlgen.Seek" + order, ""},
		{"after a WITH",
			"WITH w AS (SELECT id, n FROM t) SELECT id:int64, n:int64 FROM w WHERE :after:sqlgen.Seek" + order, ""},
		{"beside a subquery with a UNION",
			"SELECT id:int64, n:int64 FROM t WHERE id IN (SELECT id FROM u UNION SELECT id FROM v)" +
				" AND :after:sqlgen.Seek" + order, ""},
		{"inside a derived table",
			"SELECT id:int64, n:int64 FROM (SELECT id, abs(n - :x:int64) AS n FROM t WHERE :after:sqlgen.Seek) AS d" +
				order,
			notOuter},
		{"inside a CTE",
			"WITH w AS (SELECT id, n FROM t WHERE :after:sqlgen.Seek) SELECT id:int64, n:int64 FROM w" + order,
			notOuter},
		{"in the first arm of a UNION",
			"SELECT id:int64, n:int64 FROM t WHERE :after:sqlgen.Seek UNION ALL SELECT id, n FROM u" + order,
			compound},
		{"in the last arm of a UNION",
			"SELECT id:int64, n:int64 FROM t UNION ALL SELECT id, n FROM u WHERE :after:sqlgen.Seek" + order,
			compound},
		{"in grouping parentheses", "SELECT id:int64, n:int64 FROM t WHERE (n > 0 AND :after:sqlgen.Seek)" + order, ""},
		{"in parentheses in an optional block",
			"SELECT id:int64, n:int64 FROM t WHERE TRUE {?F: AND (:after:sqlgen.Seek)}" + order, ""},
		{"after IS DISTINCT FROM",
			"SELECT id:int64, n:int64 FROM t WHERE n IS DISTINCT FROM 3 AND :after:sqlgen.Seek" + order, ""},
		{"in an EXISTS subquery",
			"SELECT id:int64, n:int64 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE :after:sqlgen.Seek)" + order,
			notOuter},
		{"in a scalar subquery of the select list",
			"SELECT id:int64, (SELECT max(v) FROM u WHERE :after:sqlgen.Seek) AS n:int64 FROM t" + order, notOuter},
		{"in grouping parentheses around a subquery",
			"SELECT id:int64, n:int64 FROM t WHERE ((SELECT 1 FROM u WHERE :after:sqlgen.Seek) = 1)" + order, notOuter},
		{"in the ON of an outer join",
			"SELECT t.id:int64, t.n:int64 FROM t LEFT JOIN u ON u.t_id = t.id AND :after:sqlgen.Seek" + order,
			"not of its ON clause"},
		{"in QUALIFY", "SELECT id:int64, n:int64 FROM t WHERE n > 0 QUALIFY :after:sqlgen.Seek" + order,
			"not of its QUALIFY clause"},
		{"after a subquery with its own clauses",
			"SELECT id:int64, n:int64 FROM t WHERE n IN (SELECT n FROM u ORDER BY n LIMIT 1) AND :after:sqlgen.Seek" +
				order, ""},
		{"in an ON after a subquery with its own WHERE",
			"SELECT t.id:int64, t.n:int64 FROM t LEFT JOIN u ON u.t_id = t.id" +
				" AND EXISTS (SELECT 1 FROM v WHERE v.k = u.k) AND :after:sqlgen.Seek" + order, "not of its ON clause"},
		{"in an INSERT ... SELECT",
			"INSERT INTO z (id, n) SELECT id, n * 2 FROM t WHERE :after:sqlgen.Seek" + order +
				" RETURNING id:int64, n:int64",
			"sqlgen.Seek pages a SELECT statement only"},
		{"in an UPDATE",
			"UPDATE t SET n = n + 1 WHERE :after:sqlgen.Seek RETURNING id:int64, n:int64" + order,
			"sqlgen.Seek pages a SELECT statement only"},
	}
	for _, c := range cases {
		for _, family := range []string{"postgres", "mysql", "sqlite"} {
			t.Run(c.name+"/"+family, func(t *testing.T) {
				t.Parallel()
				sd := stmtDialect{known: true, style: engineStyle[family], family: family}
				_, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: c.sql}, sd)
				if c.err == "" && err != nil {
					t.Fatal(err)
				}
				if c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)) {
					t.Fatalf("err = %v, want one with %q", err, c.err)
				}
			})
		}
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
