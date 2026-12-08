package gen

import (
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/genrt"
)

// Brackets are an identifier quote only where the dialect has it (SQLite's [name]); everywhere else they are the
// array constructor and subscripts, and the placeholders inside them are placeholders.
func TestBracketsAreIdentifierQuotesOnlyOnSQLite(t *testing.T) {
	t.Parallel()
	compile := func(t *testing.T, family, sql string) (*compiledStmt, error) {
		t.Helper()
		return compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql}, stmtDialect{known: true, style: engineStyle[family], family: family})
	}
	joined := func(cs *compiledStmt) string { return strings.Join(cs.Root.Segments, "\x00") }
	squash := func(s string) string { return strings.Join(strings.Fields(strings.ReplaceAll(s, "\x00", "")), "") }

	for _, family := range []string{"postgres", "cockroachdb", "mysql", "mariadb"} {
		t.Run(family, func(t *testing.T) {
			t.Parallel()
			for _, tc := range []struct{ name, sql, want string }{
				{"constructor", "SELECT id:int64 FROM t WHERE tags && ARRAY[:a:string, :b:string]", "SELECT id FROM t WHERE tags && ARRAY[\x00, \x00]"},
				{"constructor with casts", "SELECT id:int64 FROM t WHERE ids = ARRAY[:a:int64::bigint, CAST(:b:int64 AS bigint)]", "SELECT id FROM t WHERE ids = ARRAY[\x00::bigint, CAST(\x00 AS bigint)]"},
				{"a parameter declared earlier", "SELECT id:int64 FROM t WHERE a = :root:int64 AND path = ARRAY[:root::bigint]", "SELECT id FROM t WHERE a = \x00 AND path = ARRAY[\x00::bigint]"},
				{"recursive CTE", "WITH RECURSIVE r AS (SELECT :root:int64 AS id, ARRAY[:root] AS path UNION ALL SELECT t.id, r.path || t.id FROM t JOIN r ON t.parent = r.id) SELECT id:int64 FROM r",
					"WITH RECURSIVE r AS (SELECT \x00 AS id, ARRAY[\x00] AS path UNION ALL SELECT t.id, r.path || t.id FROM t JOIN r ON t.parent = r.id) SELECT id FROM r"},
				{"nested", "SELECT id:int64 FROM t WHERE m = ARRAY[ARRAY[:a:int64, 2], ARRAY[3, :b:int64]]", "SELECT id FROM t WHERE m = ARRAY[ARRAY[\x00, 2], ARRAY[3, \x00]]"},
				{"subscripts", "SELECT id:int64 FROM t WHERE tags[1] = :a:string AND m[2][3] = 4", "SELECT id FROM t WHERE tags[1] = \x00 AND m[2][3] = 4"},
				{"a slice with a column bound", "SELECT id:int64 FROM t WHERE tags[lo:hi] = :a:string", "SELECT id FROM t WHERE tags[lo:hi] = \x00"},
				{"a slice bound that is a call", "SELECT id:int64 FROM t WHERE x[f(i):j] = :a:int64", "SELECT id FROM t WHERE x[f(i):j] = \x00"},
				{"a slice bound that is a parenthesis", "SELECT id:int64 FROM t WHERE x[(i+1):j] = :a:int64", "SELECT id FROM t WHERE x[(i+1):j] = \x00"},
				{"a slice bound that is a subscript", "SELECT id:int64 FROM t WHERE x[a[1]:j] = :a:int64", "SELECT id FROM t WHERE x[a[1]:j] = \x00"},
				{"a slice bound that is quoted", "SELECT id:int64 FROM t WHERE x[\"lo\":j] = :a:int64", "SELECT id FROM t WHERE x[\"lo\":j] = \x00"},
				{"a slice with a parameter bound", "SELECT id:int64 FROM t WHERE k = :j:int64 AND x[f(i) : :j] = :a:int64", "SELECT id FROM t WHERE k = \x00 AND x[f(i) : \x00] = \x00"},
				{"a slice in the select list", "SELECT tags[lo:hi] AS s:string FROM t WHERE id = :a:int64", "SELECT tags[lo:hi] AS s FROM t WHERE id = \x00"},
				{"a slice of constants", "SELECT id:int64 FROM t WHERE tags[1:2] = :a:string", "SELECT id FROM t WHERE tags[1:2] = \x00"},
				{"an array cast", "SELECT id:int64 FROM t WHERE ids = '{1,2}'::int[] AND x = :a:int64", "SELECT id FROM t WHERE ids = '{1,2}'::int[] AND x = \x00"},
				{"brackets in a literal, an identifier, a comment", "SELECT id:int64 FROM t WHERE a = '[:x]' AND \"b[:y]\" = :a:int64 -- [:z\n", "SELECT id FROM t WHERE a = '[:x]' AND \"b[:y]\" = \x00 -- [:z"},
				{"brackets in a dollar-quoted string", "SELECT id:int64 FROM t WHERE a = $$[:x$$ AND b = :a:int64", "SELECT id FROM t WHERE a = $$[:x$$ AND b = \x00"},
				{"a comma inside brackets is not an item separator", "SELECT ARRAY[1, 2] AS a:string, id:int64 FROM t", "FROM t"},
			} {
				if strings.Contains(tc.sql, "$$") && (family == "mysql" || family == "mariadb") {
					continue // no dollar quoting on MySQL: $$ is text there
				}
				cs, err := compile(t, family, tc.sql)
				if err != nil {
					t.Errorf("%s: %v", tc.name, err)
					continue
				}
				// the select list is spliced out of the segments (SelectColExprs): compare the whole text, blanks aside
				text := joined(cs) + " " + strings.Join(cs.SelectColExprs, " ")
				for _, frag := range strings.FieldsFunc(tc.want, func(r rune) bool { return r == 0 }) {
					if !strings.Contains(squash(text), squash(frag)) && !strings.Contains(squash(joined(cs)), squash(frag)) {
						t.Errorf("%s: %q is not in\n  %q (select list %q)", tc.name, frag, joined(cs), cs.SelectColExprs)
					}
				}
				var slots int
				for _, sl := range cs.Root.Slots {
					if sl.Kind == genrt.SlotScalar {
						slots++
					}
				}
				if want := strings.Count(tc.want, "\x00"); slots != want {
					t.Errorf("%s: %d parameter slots, want %d (%q)", tc.name, slots, want, joined(cs))
				}
			}
			if _, err := compile(t, family, "SELECT id:int64 FROM t WHERE a = ARRAY[:a:int64"); err == nil || !strings.Contains(err.Error(), "unbalanced brackets") {
				t.Errorf("an unclosed bracket: err = %v", err)
			}
			if _, err := compile(t, family, "SELECT id:int64 FROM t WHERE a = 1]"); err == nil || !strings.Contains(err.Error(), "unmatched closing bracket") {
				t.Errorf("an unmatched ]: err = %v", err)
			}
		})
	}

	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		cs, err := compile(t, "sqlite", "SELECT [id] AS id:int64, [my col] AS mc:string FROM [t] WHERE [a:b] = :a:int64 AND x = '[' AND y = :a")
		if err != nil {
			t.Fatal(err)
		}
		if got, want := squash(joined(cs)+strings.Join(cs.SelectColExprs, ",")), squash("FROM [t] WHERE [a:b] = \x00 AND x = '[' AND y = \x00"); !strings.Contains(got, want) {
			t.Errorf("got %q want it to hold %q", got, want)
		}
		if got := strings.Join(cs.SelectColExprs, ","); got != "[id] AS id,[my col] AS mc" {
			t.Errorf("select list %q", got)
		}
		var slots int
		for _, sl := range cs.Root.Slots {
			if sl.Kind == genrt.SlotScalar {
				slots++
			}
		}
		if slots != 2 {
			t.Errorf("%d parameter slots, want 2 (the [a:b] identifier holds none)", slots)
		}
		if _, err := compile(t, "sqlite", "SELECT id:int64 FROM [t WHERE a = :a:int64"); err == nil || !strings.Contains(err.Error(), "unclosed bracket-quoted identifier") {
			t.Errorf("an unclosed [identifier: err = %v", err)
		}
	})
}

// A :name that reads as a placeholder and is still in the SQL after generation fails the generation. Nothing else
// does: literals, quoted identifiers, dollar quotes, comments, casts, ":=", subscripts and (SQLite) [identifiers].
func TestLeftoverParam(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		sql      string
		sqlite   bool
		wantName string // "" none
	}{
		{"SELECT 1", false, ""},
		{"SELECT :a", false, "a"},
		{"SELECT x = :a_1b", false, "a_1b"},
		{"SELECT f(:a, :b)", false, "a"},
		{"SELECT ARRAY[:a, :b]", false, "a"},
		{"SELECT ARRAY[1, 2], x[1], x[lo:hi], x[1:2], y::int[], z::text", false, ""},
		{"SELECT 'a :b', \"c :d\", `e :f`, $$ :g $$, $t$ :h $t$", false, ""},
		{"SELECT 1 -- :a\n", false, ""},
		{"SELECT 1 /* :a */", false, ""},
		{"SELECT 1 /* :a", false, ""},
		{"SELECT 'it''s :a', \"q\"\"uote :b\"", false, ""},
		{"SELECT a := 1, @v := 2, f(named := 3)", false, ""},
		{"SELECT x::text, y::int4, z :: text", false, ""},
		{"SELECT a->>'k', b#>'{x}', c ? 'k', d ?| array['a'], e @> '{}'", false, ""},
		{"SELECT '12:30'::time, :a", false, "a"},
		{"SELECT $1, $2", false, ""},
		{"SELECT 1 FROM t WHERE a = $$x$$ AND b = :late", false, "late"},
		{"SELECT [a:b], [c d] FROM [t:u]", true, ""},
		{"SELECT [a:b], :c FROM t", true, "c"},
		{"SELECT [a, :b FROM t", true, ""}, // an unclosed [ is the statement scanner's error, not this check's
		{"SELECT [a:b] FROM t", false, ""},
		{"SELECT [a :b] FROM t", false, "b"},
		{"SELECT x :a", false, "a"},
		{"SELECT x[f(i):j], x[(i):j], x[a[1]:j], x[\"lo\":j]", false, ""},
		{"SELECT f(i):j", false, "j"},
		{"SELECT x[f(i) :j]", false, "j"},
		{"SELECT x:1, x: a", false, ""},
	} {
		lx := lexerFor("postgres")
		if tc.sqlite {
			lx = lexerFor("sqlite")
		}
		got, ok := leftoverParam(lx, tc.sql)
		if ok != (tc.wantName != "") || got != tc.wantName {
			t.Errorf("leftoverParam(%q, sqlite=%v) = %q, %v; want %q", tc.sql, tc.sqlite, got, ok, tc.wantName)
		}
	}
	root := &parsedBlock{
		Segments: []string{"SELECT 1 ", " FROM t WHERE x = ", " {opt}"},
		Slots: []slotRef{
			{Kind: genrt.SlotScalar},
			{Kind: genrt.SlotOptBlock, Inner: &parsedBlock{Segments: []string{"AND y = :oops"}}},
		},
	}
	err := checkNoUnresolvedParams("Stmt", root, "postgres")
	if err == nil || !strings.Contains(err.Error(), ":oops") || !strings.Contains(err.Error(), "statement Stmt") {
		t.Errorf("a placeholder in an optional block: err = %v", err)
	}
	tuple := &parsedBlock{
		Segments: []string{"INSERT INTO t VALUES ", ""},
		Slots:    []slotRef{{Kind: genrt.SlotTupleSlice, Tuple: &tupleStructDef{Segments: []string{"(", ", :oops)"}}}},
	}
	if err := checkNoUnresolvedParams("Stmt", tuple, "postgres"); err == nil || !strings.Contains(err.Error(), ":oops") {
		t.Errorf("a placeholder in a tuple template: err = %v", err)
	}
}
