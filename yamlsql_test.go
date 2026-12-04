package sqlgen

import (
	"strings"
	"testing"
)

// A sql: value whose YAML form loses or moves text is refused, wherever it sits (review 2026-12-03, design
// P1-1): YAML reads it before sqlgen does.
func TestYAMLSQLScalarsThatLoseText(t *testing.T) {
	t.Parallel()
	const head = "package: p\ndialect: mysql\nstatements:\n"
	for _, c := range []struct{ name, stmts, err string }{
		{"trailing comment", "  - name: D\n    kind: exec\n    sql: DELETE FROM t WHERE a = :a:int64 #AND id = :id:int64\n", `sqlgen: line 6: statement D: the sql: value (of "D") is followed by "#AND`},
		{"plain over two lines", "  - name: D\n    kind: exec\n    sql: DELETE FROM t -- x\n      WHERE a = :a:int64\n", "plain scalar over several lines"},
		{"folded", "  - name: D\n    kind: exec\n    sql: >\n      DELETE FROM t -- x\n      WHERE a = :a:int64\n", "folded block scalar"},
		{"double quoted over two lines", "  - name: D\n    kind: exec\n    sql: \"DELETE FROM t -- x\n      WHERE a = :a:int64\"\n", "quoted scalar over several lines"},
		{"single quoted over two lines", "  - name: D\n    kind: exec\n    sql: 'DELETE FROM t -- x\n      WHERE a = :a:int64'\n", "quoted scalar over several lines"},
		{"cond", "  - name: G\n    kind: one\n    sql: |\n      SELECT a:int64 FROM t\n    conds:\n      - name: C\n        sql: a > 1 # and a < 2\n", `(of "C") is followed by`},
		{"through an anchor", "  - name: D\n    kind: exec\n    sql: &s DELETE FROM t WHERE a = :a:int64 # b\n  - name: E\n    kind: exec\n    sql: *s\n", "is followed by"},
		{"literal block", "  - name: D\n    kind: exec\n    sql: | # a comment of the YAML\n      DELETE FROM t # a comment of the SQL\n      WHERE a = :a:int64\n", ""},
		{"quoted with a comment after it", "  - name: D\n    kind: exec\n    sql: \"DELETE FROM t WHERE a = :a:int64 # kept\" # dropped\n", ""},
		{"plain on one line", "  - name: D\n    kind: exec\n    sql: DELETE FROM t WHERE a = :a:int64\n", ""},
		{"flow mapping", "  - {name: D, kind: exec, sql: DELETE FROM t WHERE a = :a:int64}\n", ""},
		{"alias as the key", "  - name: C\n    doc: &k sql\n    kind: exec\n    sql: DELETE FROM t\n  - name: D\n    kind: exec\n    *k : DELETE FROM t WHERE a = :a:int64 #AND id = :id:int64\n", `(of "D") is followed by "#AND`},
		{"deeper comment line", "  - name: D\n    kind: exec\n    sql: DELETE FROM t WHERE a = :a:int64\n      # AND id = 3\n", `more indented line "# AND id = 3"`},
		{"deeper comment line after a blank one", "  - name: D\n    kind: exec\n    sql: DELETE FROM t WHERE a = :a:int64\n\n        # x\n", "more indented line"},
		{"comment line at the key's indentation", "  - name: D\n    kind: exec\n    sql: DELETE FROM t WHERE a = :a:int64\n    # a comment of the YAML\n  # another\n", ""},
		{"comment line under a sequence entry", "  - sql: DELETE FROM t WHERE a = :a:int64\n    # a comment of the YAML\n    name: D\n    kind: exec\n", ""},
		{"comment after a flow mapping entry", "  - {sql: DELETE FROM t WHERE a = :a:int64,\n        # a comment of the YAML\n      name: D, kind: exec}\n", ""},
		{"non-ASCII text before the value", "  - {name: D, doc: \"caffè ☕\", kind: exec, sql: DELETE FROM t WHERE a = :a:int64}\n", ""},
		{"non-ASCII text before a trailing comment", "  - {name: D, doc: \"caffè\", kind: exec, sql: DELETE FROM t WHERE a = :a:int64 # b\n    }\n", "is followed by"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			_, err := GenerateFromYAML([]byte(head + c.stmts))
			if c.err == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Fatalf("err = %v, want one containing %q", err, c.err)
			}
		})
	}
}
