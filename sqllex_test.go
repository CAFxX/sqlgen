package sqlgen

import (
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// lexCompile compiles one statement for a dialect and renders it with every optional block off, as the
// runtime sends it with '?' or $n placeholders.
func lexCompile(family string, kind QueryKind, sqlText string, conds ...CondSpec) (*compiledStmt, string, error) {
	cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: kind, SQL: sqlText, Conds: conds}, stmtDialect{known: true, style: engineStyle[family], family: family})
	if err != nil {
		return nil, "", err
	}
	desc := blockDescriptor(cs, &cs.Root, true)
	return cs, rt.BuildComposedSQL(desc, &rt.RenderInput{}, engineStyle[family]), nil
}

// The statement text is read as the target server reads it (review 2026-12-03, F1, F2, F2b, F3, F7): a
// parameter-looking token inside a comment or a string is never a parameter, a parameter outside them always
// is, and a text whose reading depends on server settings is refused at generate time.
func TestStatementLexingMatchesTheServer(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, family, sql string
		params            int    // the parameters sqlgen binds
		rendered          string // a fragment of the SQL the server gets ("" to skip)
		err               string // a fragment of the generate-time error ("" for none)
	}{
		// F1: MySQL's # comment
		{"F1 hash comment", "mysql", "INSERT INTO t (id, body) VALUES (:id:int64, 'x')  # old body = :body:string", 1, "# old body = :body:string", ""},
		{"F1 hash comment mariadb", "mariadb", "DELETE FROM t WHERE tenant = :t:int64 # AND id = :id:int64", 1, "# AND id = :id:int64", ""},
		{"hash is an operator on PostgreSQL", "postgres", "SELECT a:int64 FROM t WHERE b = 1 # :x:int64", 1, "1 # $1", ""},
		{"hash on SQLite is a parameter", "sqlite", "SELECT a:int64 FROM t WHERE b = #x", 0, "", "is a parameter on SQLite"},
		// MySQL "--" is a comment only before a blank or a control character
		{"mysql dash without blank", "mysql", "SELECT a:int64 FROM t WHERE b = 1 --:x:int64", 1, "1 --?", ""},
		{"mysql dash with blank", "mysql", "SELECT a:int64 FROM t WHERE b = 1 -- :x:int64", 0, "-- :x:int64", ""},
		{"mysql dash at the end", "mysql", "SELECT a:int64 FROM t WHERE b = :b:int64 --", 1, "", ""},
		{"V1 lone CR in a cockroachdb line comment", "cockroachdb", "SELECT x:int64 FROM t WHERE true -- note\r{?Only: AND x = 1}", 0, "", "CockroachDB does not"},
		{"V1 lone CR in a postgres line comment", "postgres", "SELECT x:int64 FROM t WHERE b = :b:int64 -- note\rAND c = 1", 0, "", "carriage return"},
		{"CR LF ends a postgres line comment", "postgres", "SELECT x:int64 FROM t -- note\r\nWHERE b = :b:int64", 1, "\r\nWHERE b = $1", ""},
		{"V5 digit after a slot", "postgres", "SELECT x:int64 FROM t WHERE b = {?C::b:int64}0", 0, "", "right after a parameter"},
		{"V5 digit after a slot mysql", "mysql", "SELECT x:int64 FROM t WHERE b = {?C::b:int64}0", 0, "", "right after a parameter"},
		{"V6 dash before a control byte", "mysql", "SELECT x:int64 FROM t WHERE b = 1 --\x01 :b:int64", 0, "", "not on TiDB"},
		{"dash before a tab", "mysql", "SELECT x:int64 FROM t WHERE b = :b:int64 --\tx", 1, "", ""},
		{"postgres dash without blank", "postgres", "SELECT a:int64 FROM t WHERE b = :b:int64 --:x:int64", 1, "--:x:int64", ""},
		// F2: backslash escapes in MySQL strings: refused where the two sql_mode readings end differently
		{"F2 escaped quotes", "mysql", `SELECT id:int64 FROM t WHERE body = 'it\'s' OR body = :b:string`, 0, "", "NO_BACKSLASH_ESCAPES"},
		{"F2 one long string", "mysql", `SELECT id:int64 FROM t WHERE body = 'a\' OR body = :b:string OR body = \'z'`, 0, "", "NO_BACKSLASH_ESCAPES"},
		{"F2 double-quoted string", "mysql", `SELECT id:int64 FROM t WHERE body = "a\" OR body = :b:string OR body = \"z"`, 0, "", "ANSI_QUOTES"},
		{"backslash not before a quote", "mysql", `SELECT id:int64 FROM t WHERE body LIKE 'a\_b%' AND x = :x:int64 AND y = '\\'`, 1, `'a\_b%' AND x = ? AND y = '\\'`, ""},
		{"doubled quote", "mysql", `SELECT id:int64 FROM t WHERE body = 'it''s :x' AND y = :y:int64`, 1, `'it''s :x' AND y = ?`, ""},
		{"backtick has no escapes", "mysql", "SELECT id:int64 FROM `a\\` WHERE y = :y:int64", 1, "", ""},
		// F3 / F7: a backslash is an ordinary character in PostgreSQL standard strings and on SQLite
		{"F3 sqlite backslash", "sqlite", `SELECT path:string FROM t WHERE id = :id:int64 AND path <> 'C:\' GROUP BY path`, 1, `'C:\' GROUP BY path`, ""},
		{"F3 postgres backslash before the quote", "postgres", `SELECT path:string FROM t WHERE path <> 'C:\' AND id = :id:int64`, 0, "", "standard_conforming_strings"},
		{"postgres backslash elsewhere", "postgres", `SELECT path:string FROM t WHERE path <> 'C:\x' AND id = :id:int64`, 1, `'C:\x' AND id = $1`, ""},
		{"F7 escape string", "postgres", `SELECT a:int64 FROM t WHERE s = E'it\'s :x:int64' AND b = :b:int64`, 1, `E'it\'s :x:int64' AND b = $1`, ""},
		{"F7 escape string lower case", "cockroachdb", `SELECT a:int64 FROM t WHERE s = e'\\' AND b = :b:int64`, 1, `e'\\' AND b = $1`, ""},
		{"a word ending in e is not a prefix", "postgres", `SELECT a:int64 FROM t WHERE s = some'x' AND b = :b:int64`, 1, "", ""},
		{"F7 nested comments", "postgres", "SELECT x:int64 FROM t WHERE true /* outer /* inner */ AND x = :x:int64 */", 0, "/* outer /* inner */ AND x = :x:int64 */", ""},
		{"F7 nested comments cockroach", "cockroachdb", "SELECT x:int64 FROM t WHERE true /* a /* b */ :x:int64 */ AND y = :y:int64", 1, "*/ AND y = $1", ""},
		{"mysql comments do not nest", "mysql", "SELECT x:int64 FROM t WHERE true /* a /* b */ AND y = :y:int64", 1, "*/ AND y = ?", ""},
		{"sqlite comments do not nest", "sqlite", "SELECT x:int64 FROM t WHERE true /* a /* b */ AND y = :y:int64", 1, "*/ AND y = ?", ""},
		{"unclosed nested comment", "postgres", "SELECT x:int64 FROM t /* a /* b */ WHERE y = :y:int64", 0, "", "unclosed block comment"},
		// dollar quoting
		{"dollar quote", "postgres", "SELECT a:int64 FROM t WHERE s = $q$ :x:int64 $q$ AND b = :b:int64", 1, "$q$ :x:int64 $q$ AND b = $1", ""},
		{"dollar inside a word", "postgres", "SELECT a$b$ AS x:int64 FROM t WHERE c = :c:int64", 1, "", ""},
		{"dollar quote after a number", "postgres", "SELECT a:int64 FROM t WHERE s = 1$q$x$q$ AND b = :b:int64", 0, "", "put a space before it"},
		{"non-ASCII dollar tag", "postgres", "SELECT a:int64 FROM t WHERE s = $é$ :x:int64 $é$ AND b = :b:int64", 1, "$é$ AND b = $1", ""},
		{"no dollar quoting on MySQL", "mysql", "SELECT a:int64 FROM t WHERE s = '$q$' AND b = :b:int64", 1, "", ""},
		// executable comments and hints
		{"hint", "mysql", "SELECT /*+ MAX_EXECUTION_TIME(1000) INDEX(t `i`) */ a:int64 FROM t WHERE b = :b:int64", 1, "/*+ MAX_EXECUTION_TIME(1000) INDEX(t `i`) */", ""},
		{"versioned comment", "mariadb", "SELECT a:int64 FROM t /*!50000 FORCE INDEX (i) */ WHERE b = :b:int64", 1, "", ""},
		{"executable comment with a parameter", "mysql", "SELECT a:int64 FROM t WHERE b = 1 /*!50000 AND c = :c:int64 */", 0, "", "cannot hold a parameter"},
		{"executable comment with a placeholder", "mysql", "SELECT a:int64 FROM t WHERE b = 1 /*M! AND c = ? */", 0, "", "cannot hold a parameter"},
		{"tidb comment with a string", "mysql", "SELECT a:int64 FROM t WHERE b = 1 /*T! AND c = '*/' */", 0, "", "read differently"},
		{"plain comment with a quote", "mysql", "SELECT a:int64 FROM t WHERE b = :b:int64 /* don't */", 1, "/* don't */", ""},
		{"executable comment on PostgreSQL is a comment", "postgres", "SELECT a:int64 FROM t WHERE b = :b:int64 /*! :c:int64 */", 1, "", ""},
		// SQLite quoting and parameters
		{"sqlite brackets", "sqlite", "SELECT [a:b] AS x:int64 FROM t WHERE c = :c:int64", 1, "[a:b] AS x FROM t WHERE c = ?", ""},
		{"sqlite at parameter", "sqlite", "SELECT a:int64 FROM t WHERE c = @c", 0, "", "is a parameter on SQLite"},
		{"sqlite dollar parameter", "sqlite", "SELECT a:int64 FROM t WHERE c = $c", 0, "", "is a parameter on SQLite"},
		{"sqlite numbered parameter", "sqlite", "SELECT a:int64 FROM t WHERE c = :1", 0, "", "is a parameter on SQLite"},
		{"sqlite dollar inside a word", "sqlite", "SELECT a$b:int64 FROM t WHERE c = :c:int64", 1, "", ""},
		// joins of the rendered text: an optional block next to a "-", a parameter next to a quote
		{"seam makes a comment", "postgres", "SELECT a:int64 FROM t WHERE b = 2 -{?F:- 1} AND c = :c:int64", 0, "", "does not read as sqlgen wrote it"},
		{"seam makes a mysql comment", "mysql", "SELECT a:int64 FROM t WHERE b = 2 --{?F: + 1} AND c = :c:int64", 0, "", "does not read as sqlgen wrote it"},
		{"parameter after a quote", "mysql", "SELECT a:int64 FROM t WHERE b = 'x':c:string", 0, "", "right next to a quote"},
		{"parameter before a quote", "mysql", "SELECT a:int64 FROM t WHERE b = :c:string'x'", 0, "", "right next to a quote"},
		{"seam fine with a space", "postgres", "SELECT a:int64 FROM t WHERE b = 2 - {?F:- 1} AND c = :c:int64", 1, "2 -  AND c = $1", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			kind := KindMany
			if strings.HasPrefix(c.sql, "INSERT") || strings.HasPrefix(c.sql, "DELETE") {
				kind = KindExec
			}
			cs, got, err := lexCompile(c.family, kind, c.sql)
			if c.err != "" {
				if err == nil || !strings.Contains(err.Error(), c.err) {
					t.Fatalf("%s: err = %v, want one containing %q (rendered %q)", c.sql, err, c.err, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("%s: %v", c.sql, err)
			}
			if len(cs.Params) != c.params {
				t.Errorf("%s: %d parameters, want %d (rendered %q)", c.sql, len(cs.Params), c.params, got)
			}
			if !strings.Contains(got, c.rendered) {
				t.Errorf("%s: rendered %q, want it to contain %q", c.sql, got, c.rendered)
			}
		})
	}
}

// A line comment never swallows what the runtime writes after a piece of the statement: the next statement of
// a batch (where the MySQL flavor inlines values: a string with a line break would end the comment and run),
// the parenthesis around a seek expression.
func TestTrailingLineCommentsAreEnded(t *testing.T) {
	t.Parallel()
	_, got, err := lexCompile("mysql", KindExec, "INSERT INTO t (id, body) VALUES (:id:int64, 'x')  # old body = :body:string")
	if err != nil || !strings.HasSuffix(got, "# old body = :body:string\n") {
		t.Fatalf("rendered %q, %v: want the comment ended by a line break", got, err)
	}
	cs, got, err := lexCompile("postgres", KindMany, "SELECT a -- x\n AS k:int64, b:int64 FROM t WHERE c = :c:int64")
	if err != nil || len(cs.SelectColExprs) != 2 || !strings.Contains(got, "a -- x\n AS k, b FROM t WHERE c = $1") {
		t.Fatalf("rendered %q (columns %q), %v", got, cs.SelectColExprs, err)
	}
	cs, _, err = lexCompile("mariadb", KindOne, "SELECT a # x\n AS k:int64 FROM t WHERE c = :c:int64")
	if err != nil {
		t.Fatal(err)
	}
	if got := blockDescriptor(cs, &cs.Root, true).ResultExpr; got != "a # x\n" {
		t.Fatalf("result expression %q", got)
	}
	if got := parenthesizeSeekExpr(lexerFor("mysql"), "a # x"); got != "(a # x\n)" {
		t.Fatalf("seek expression %q", got)
	}
}

// A positional ORDER BY after a "--" glued to a parameter is seen: on MySQL that "--" is two minus signs once
// the parameter is rendered, so the statement gets no projection that would move the column it names.
func TestPositionalReferenceAfterDashBeforeSlot(t *testing.T) {
	t.Parallel()
	cs, _, err := lexCompile("mysql", KindMany, "SELECT a:int64, b:int64 FROM t WHERE x = 1 --:p:int64 ORDER BY 2")
	if err != nil {
		t.Fatal(err)
	}
	if cs.SelectCols {
		t.Fatal("the statement got a SelectCols projection although it orders by position")
	}
}

// F2b: a condition is read with the same rules as its statement, and its arguments go where the generator
// put markers, never where the text has a '?' of its own.
func TestCondLexingMatchesTheServer(t *testing.T) {
	t.Parallel()
	const stmt = "SELECT id:int64, body:string FROM notes WHERE id = :id:int64"
	for _, c := range []struct {
		name, family, cond, marked, err string
	}{
		{"F2b escaped quote", "mysql", `body = 'a\' OR body = :b:string OR body = \'z'`, "", "NO_BACKSLASH_ESCAPES"},
		{"hash comment", "mysql", "body = :b:string # x", "", "comment is not allowed"},
		{"jsonb operator", "postgres", "body::jsonb ? 'k' AND id > :n:int64", "body::jsonb ? 'k' AND id > \x00", ""},
		{"question mark in a dollar quote", "postgres", "body = $q$?$q$ AND id > :n:int64", "body = $q$?$q$ AND id > \x00", ""},
		{"question mark in a string", "mysql", "body <> '?' AND id > :n:int64", "body <> '?' AND id > \x00", ""},
		{"parameter after a quote", "mysql", "body = 'x':b:string", "", "right next to a quote"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cs, _, err := lexCompile(c.family, KindMany, stmt, CondSpec{Name: "C", SQL: c.cond})
			if c.err != "" {
				if err == nil || !strings.Contains(err.Error(), c.err) {
					t.Fatalf("err = %v, want one containing %q", err, c.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cs.Conds[0].Marked; got != c.marked {
				t.Fatalf("marked %q, want %q", got, c.marked)
			}
		})
	}
}

// F3: the decomposition of a chunked statement reads strings as the server does, so a backslash does not
// hide a GROUP BY on SQLite.
func TestDecompositionReadsBackslashesAsTheServer(t *testing.T) {
	t.Parallel()
	cs, _, err := lexCompile("sqlite", KindMany, `SELECT path:string FROM t WHERE id IN (:ids:[]int64) AND path <> 'C:\' GROUP BY path`)
	if err != nil {
		t.Fatal(err)
	}
	if !cs.CanBatch || cs.Decomposable {
		t.Fatalf("CanBatch %v, Decomposable %v (%s): a GROUP BY statement must not be chunked", cs.CanBatch, cs.Decomposable, cs.NotDecomposableWhy)
	}
	cs, _, err = lexCompile("mysql", KindMany, `SELECT path:string FROM t WHERE id IN (:ids:[]int64) AND path <> 'C:\\' GROUP BY path`)
	if err != nil {
		t.Fatal(err)
	}
	if !cs.CanBatch || cs.Decomposable {
		t.Fatalf("mysql: CanBatch %v, Decomposable %v: a GROUP BY statement must not be chunked", cs.CanBatch, cs.Decomposable)
	}
}

// FuzzSQLLexer checks the tokenizer's invariants on any text and dialect: a token ends after it starts and
// within the text, a text with no token at a byte is left to the caller, and an accepted statement built
// around the text renders placeholders exactly where the server reads them (checkRenderedPlaceholders runs
// inside compileStatement; this makes it run on adversarial text).
func FuzzSQLLexer(f *testing.F) {
	for _, s := range []string{
		"# x\n:a:int64", "--x :a:int64", "-- :a:int64\n", `'a\' :a:int64 \''`, `"a\" :a:int64"`, "/* /* */ :a:int64 */",
		"E'\\' :a:int64'", "$q$ :a:int64 $q$", "1$q$x$q$", "/*!50000 :a:int64 */", "/*+ INDEX(t `i`) */", "[a :a:int64]",
		"@a", "#a", "$a", ":1", "-{?F:- 1} :a:int64", "'x':a:string", "U&'\\' :a:int64'", "$é$ :a:int64 $é$", "{?C::A:A}0",
	} {
		f.Add(s)
	}
	families := []string{"postgres", "cockroachdb", "mysql", "mariadb", "sqlite"}
	f.Fuzz(func(t *testing.T, s string) {
		for _, fam := range families {
			lx := lexerFor(fam)
			for i := 0; i < len(s); {
				end, kind, err := lx.token(s, i)
				if end < i || end > len(s) || (kind == tokNone) != (end == i) && err == nil {
					t.Fatalf("%s %q at %d: (%d, %v, %v)", fam, s, i, end, kind, err)
				}
				if lx.skip(s, i) != end {
					t.Fatalf("%s %q at %d: skip %d, token %d", fam, s, i, lx.skip(s, i), end)
				}
				i = max(end, i+1)
			}
			if _, _, err := lexCompile(fam, KindMany, "SELECT a:int64 FROM t WHERE b = :b:int64 AND "+s); err != nil && strings.Contains(err.Error(), "internal error") {
				t.Fatalf("%s %q: %v", fam, s, err)
			}
		}
	})
}

// The lexer's own table: where each token ends, per dialect.
func TestSQLLexerTokens(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		family, s string
		end       int // -1: an error
		kind      tokKind
	}{
		{"mysql", "# x\ny", 3, tokComment},
		{"postgres", "# x", 0, tokNone},
		{"mysql", "--\tx\ny", 4, tokComment},
		{"mysql", "--\x01", -1, tokComment}, // TiDB: an operator
		{"mysql", "--x", 0, tokNone},
		{"mysql", "--", 2, tokComment},
		{"postgres", "-- x\ry", -1, tokComment}, // CockroachDB: up to the line feed
		{"postgres", "-- x\r\ny", 4, tokComment},
		{"sqlite", "-- x\ry", 6, tokComment},
		{"postgres", "/* /* */ */x", 11, tokComment},
		{"mysql", "/* /* */ */x", 8, tokComment},
		{"mysql", `'a\'b'x`, -1, tokString}, // ends at 4 with NO_BACKSLASH_ESCAPES
		{"mysql", `'a\\'x`, 5, tokString},
		{"mysql", `'a\'`, -1, tokString},
		{"mysql", `"a"x`, 3, tokString},
		{"postgres", `"a"x`, 3, tokQuotedIdent},
		{"postgres", `'a\'`, -1, tokString},
		{"postgres", `'a\\'`, 5, tokString},
		{"sqlite", `'a\'`, 4, tokString},
		{"sqlite", "[a'b]x", 5, tokQuotedIdent},
		{"mysql", "[a]", 0, tokNone},
		{"postgres", "$$a$$x", 5, tokString},
		{"postgres", "$1", 0, tokNone},
		{"mysql", "$$a$$", 0, tokNone},
		{"postgres", "'a", -1, tokString},
		{"mysql", "`a``b`x", 6, tokQuotedIdent},
		{"mysql", "/*+ a */", 8, tokComment},
		{"mysql", "/*!40100 'x' */", -1, tokComment},
	} {
		end, kind, err := lexerFor(c.family).token(c.s, 0)
		if c.end < 0 {
			if err == nil || kind != c.kind {
				t.Errorf("%s %q: (%d, %v, %v), want an error and kind %v", c.family, c.s, end, kind, err, c.kind)
			}
			continue
		}
		if end != c.end || kind != c.kind || err != nil {
			t.Errorf("%s %q: (%d, %v, %v), want (%d, %v)", c.family, c.s, end, kind, err, c.end, c.kind)
		}
	}
}

// V7: a $ inside a word looks back at most 64 bytes for the start of the word (the walk was quadratic over
// a word of many $), and refuses a dollar quote after a longer word.
func TestDollarInsideAWord(t *testing.T) {
	t.Parallel()
	lx := lexerFor("postgres")
	for _, c := range []struct {
		s   string
		err bool
	}{
		{"a$q$x$q$", false},
		{"1$q$x$q$", true},
		{"a" + strings.Repeat("1", 62) + "$q$", false},
		{"1" + strings.Repeat("a", 62) + "$q$", true},
		{"a" + strings.Repeat("1", 63) + "$q$", false},
		{"a" + strings.Repeat("1", 64) + "$q$", true}, // past the walk
	} {
		i := strings.Index(c.s, "$q$")
		if end, kind, err := lx.token(c.s, i); end != i || kind != tokNone || (err != nil) != c.err {
			t.Errorf("%.12q...: (%d, %v, %v), want (%d, none, error %v)", c.s, end, kind, err, i, c.err)
		}
	}
	s := "a" + strings.Repeat("$$", 20000)
	for i := 1; i < len(s); i++ { // linear: 64 bytes back at most per $
		lx.token(s, i)
	}
}
