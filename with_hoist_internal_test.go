package sqlgen

import (
	"strings"
	"testing"
)

// analyzeWith decides, from the statement text alone, whether the top-level WITH holds a data-modifying CTE and
// where the CTE list ends. The cases attack what could fool a text scan: comments, literals, quoted names,
// nested parentheses, slots among the CTEs.
func TestAnalyzeWith(t *testing.T) {
	t.Parallel()
	// "|" marks the cut the test expects: the CTE list ends (end) at the first "|" and the statement proper
	// (main) starts at the second; "^" stands for a slot (the boundary between two segments).
	for _, tc := range []struct {
		name    string
		sql     string
		dataMod bool
		cut     bool // hoistable
	}{
		{"no with", "SELECT 1", false, false},
		{"a word that starts with with", "SELECT withdrawn FROM t", false, false},
		{"read-only with", "WITH s AS (SELECT 1)| |SELECT * FROM s", false, true},
		{"insert cte", "WITH ins AS (INSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM ins", true, true},
		{"update cte", "WITH u AS (UPDATE a SET v = 1 RETURNING id)|\n|SELECT id FROM u", true, true},
		{"delete cte", "WITH d AS (DELETE FROM a RETURNING id)| |SELECT id FROM d", true, true},
		{"merge cte", "WITH m AS (MERGE INTO a USING b ON true WHEN MATCHED THEN DO NOTHING RETURNING a.id)| |SELECT 1", true, true},
		{"upsert cte", "WITH u AS (UPSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM u", true, true},
		{"case and layout", "  wItH\n  ins   As\n(\n\tinsert into a values (1) returning id\n)| |select id from ins", true, true},
		{"leading comments", "-- WITH x AS (SELECT 1)\n/* INSERT */ WITH ins AS (INSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM ins", true, true},
		{"recursive", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r), ins AS (INSERT INTO a SELECT n FROM r RETURNING id)| |SELECT id FROM ins", true, true},
		{"recursive but read-only", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3)| |SELECT n FROM r", false, true},
		{"column list", "WITH ins(new_id, new_k) AS (INSERT INTO a VALUES (1, 'x') RETURNING id, k)| |SELECT new_id FROM ins", true, true},
		{"materialized", "WITH ins AS MATERIALIZED (INSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM ins", true, true},
		{"not materialized", "WITH s AS NOT MATERIALIZED (SELECT 1)| |SELECT * FROM s", false, true},
		{"two ctes", "WITH s AS (SELECT 1 AS x), ins AS (INSERT INTO a SELECT x FROM s RETURNING id)| |SELECT id FROM ins", true, true},
		{"quoted names", `WITH "with" AS (SELECT 1), "a b" AS (DELETE FROM a RETURNING id)| |SELECT 1`, true, true},
		{"comment between the list and the statement", "WITH ins AS (INSERT INTO a VALUES (1) RETURNING id)| -- ) , INSERT\n /* x */ |SELECT id FROM ins", true, true},
		{"comment after the cte name", "WITH ins /* AS (SELECT 1) */ AS -- (\n (INSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM ins", true, true},
		{"comment first in the body", "WITH ins AS (/* c */ -- c\n INSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM ins", true, true},
		{"parenthesis in a string", "WITH ins AS (INSERT INTO a VALUES (')') RETURNING id)| |SELECT id FROM ins", true, true},
		{"quote in a string", "WITH ins AS (INSERT INTO a VALUES ('it''s )') RETURNING id)| |SELECT id FROM ins", true, true},
		{"parenthesis in a quoted identifier", `WITH ins AS (INSERT INTO a (")") VALUES (1) RETURNING id)| |SELECT id FROM ins`, true, true},
		{"parenthesis in a dollar-quoted string", "WITH ins AS (INSERT INTO a VALUES ($$)$$) RETURNING id)| |SELECT id FROM ins", true, true},
		{"tagged dollar quote", "WITH ins AS (INSERT INTO a VALUES ($t$ ) $$ $t$) RETURNING id)| |SELECT id FROM ins", true, true},
		{"a data-modifying word in a read-only body", "WITH s AS (SELECT 'INSERT', update_count, \"delete\" FROM t /* DELETE */ -- UPDATE\n)| |SELECT * FROM s", false, true},
		{"a data-modifying word after the CTEs", "WITH s AS (SELECT 1)| |INSERT INTO a SELECT * FROM s", false, true},
		{"a read-only body in parentheses", "WITH s AS ((SELECT 1) UNION (SELECT 2))| |SELECT * FROM s", false, true},
		{"nested with in the body", "WITH s AS (WITH t AS (SELECT 1) SELECT * FROM t)| |SELECT * FROM s", false, true},
		{"locking select is not data-modifying", "WITH s AS (SELECT id FROM a FOR UPDATE)| |SELECT * FROM s", false, true},
		{"the wrapper's names", "WITH _sqlgen_op AS (INSERT INTO a VALUES (1) RETURNING id) SELECT id FROM _sqlgen_op", true, false},
		{"the wrapper's names, any case", `WITH "_SQLGEN_x1" AS (INSERT INTO a VALUES (1) RETURNING id) SELECT 1`, true, false},
		{"a slot in a body", "WITH ins AS (INSERT INTO a VALUES (^) RETURNING id)| |SELECT id FROM ins", true, true},
		{"a slot among the ctes", "WITH ins AS (INSERT INTO a VALUES (1) RETURNING id) ^ SELECT id FROM ins", true, false},
		{"a slot as the statement proper", "WITH ins AS (INSERT INTO a VALUES (1) RETURNING id) ^", true, false},
		{"slots in the statement proper", "WITH ins AS (INSERT INTO a VALUES (1) RETURNING id)| |SELECT id FROM ins WHERE id > ^ AND ^", true, true},
		{"no statement after the list", "WITH ins AS (INSERT INTO a VALUES (1) RETURNING id)", true, false},
		{"unparsable but data-modifying", "WITH ins AS INSERT INTO a VALUES (1) RETURNING id SELECT 1", true, false},
		{"unparsable, nothing modified", "WITH 1 AS (SELECT 1) SELECT 1", false, false},
		{"SEARCH clause after a CTE", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<3) SEARCH DEPTH FIRST BY n SET ord, d AS (DELETE FROM a RETURNING id) SELECT id FROM d", true, false},
		{"CYCLE clause after a CTE", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) CYCLE n SET c USING p, d AS (DELETE FROM a RETURNING id) SELECT id FROM d", true, false},
		{"nested block comments", "WITH d AS (DELETE FROM a RETURNING id)| /* a /* b */ SELECT 1 */ |SELECT id FROM d", true, true},
		{"a parenthesized statement proper", "WITH d AS (DELETE FROM a RETURNING id)| |(SELECT id FROM d)", true, true},
		{"unterminated body", "WITH ins AS (INSERT INTO a VALUES (1) SELECT 1", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var segs []string
			sql := tc.sql
			var cutEnd, cutMain = -1, -1
			if strings.Contains(sql, "|") {
				parts := strings.SplitN(sql, "|", 3)
				if len(parts) != 3 {
					t.Fatalf("bad test case %q", tc.sql)
				}
				cutEnd, cutMain = len(parts[0]), len(parts[0])+len(parts[1])
				sql = parts[0] + parts[1] + parts[2]
			}
			// "^" splits the text into segments; the cut offsets are relative to the segment that holds them
			segs = strings.Split(sql, "^")
			got := analyzeWith(lexerFor("postgres"), segs)
			if got.dataMod != tc.dataMod || got.hoistable != tc.cut {
				t.Fatalf("analyzeWith(%q) = %+v, want dataMod=%v hoistable=%v", sql, got, tc.dataMod, tc.cut)
			}
			if !tc.cut {
				return
			}
			// the cut, found back in the flat text
			base := 0
			for i := 0; i < got.seg; i++ {
				base += len(segs[i]) + 1
			}
			// "^" is one byte in the test text but a slot in the segments: the offsets of the test text equal
			// the offsets of the flat text analyzeWith builds (a slot is one NUL byte there too)
			if base+got.end != cutEnd || base+got.main != cutMain {
				t.Errorf("analyzeWith(%q): cut at (%d, %d), want (%d, %d); %+v", sql, base+got.end, base+got.main, cutEnd, cutMain, got)
			}
		})
	}
}
