package genrt

import "testing"

func TestLeadingCommand(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ sql, want string }{
		{"SELECT 1", "SELECT 1"},
		{" \t\r\n SELECT 1", "SELECT 1"},
		{"-- c\nSELECT 1", "SELECT 1"},
		{"-- c\r\nSELECT 1", "SELECT 1"},
		{"-- c\rSELECT 1", ""}, // a CR alone: PostgreSQL ends the comment, CockroachDB does not
		{"-- c", ""},
		{"/* c */SELECT 1", "SELECT 1"},
		{"/* a /* nested */ CREATE */ SELECT 1", "SELECT 1"},
		{"/* c */ -- d\n /**/SELECT 1", "SELECT 1"},
		{"/* unterminated /* */", ""},
		{"/*/ SELECT 1", ""},
		{"", ""},
		{"- 1", "- 1"},
		{"/ 1", "/ 1"},
		{"\f\v SELECT 1", "SELECT 1"},
		{"/* c */", ""},
	} {
		if got := LeadingCommand(tc.sql); got != tc.want {
			t.Errorf("LeadingCommand(%q) = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// leadingWord reads a word (or a quoted identifier) past white space, comments and parentheses, and says what
// follows it; ok is false for what cannot be told.
func TestLeadingWord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		sql, word, rest string
		unreadable      bool
	}{
		{sql: "SELECT 1", word: "SELECT", rest: " 1"},
		{sql: "  /* c */ ( -- c\n (select(1))", word: "select", rest: "(1))"},
		{sql: `"a b" TO x`, word: "a b", rest: " TO x"},
		{sql: `"a"=1`, word: "a", rest: "=1"},
		{sql: `""x`, word: "", rest: "x"},
		{sql: `"a""b"`, word: "a", rest: `"b"`}, // the doubled quote is not told apart: the rest is not a name's end
		{sql: "x", word: "x"},
		{sql: "set_config$1(", word: "set_config$1", rest: "("},
		{sql: "ünï()", word: "ünï", rest: "()"},
		{sql: "U&\"x\"", word: "U", rest: "&\"x\""},
		{sql: ":x", rest: ":x"},
		{sql: "", rest: ""},
		{sql: "/* c */", rest: ""},
		{sql: `"x`, unreadable: true},
		{sql: "/* x", unreadable: true},
		{sql: "( /* x", unreadable: true},
		{sql: "-- x\rSELECT", unreadable: true},
		{sql: "-- x", unreadable: true},
	} {
		word, rest, ok := leadingWord(tc.sql)
		if word != tc.word || rest != tc.rest || ok == tc.unreadable {
			t.Errorf("leadingWord(%q) = %q, %q, %v; want %q, %q, %v", tc.sql, word, rest, ok, tc.word, tc.rest,
				!tc.unreadable)
		}
	}
}
