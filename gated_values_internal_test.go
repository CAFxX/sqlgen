package sqlgen

import "testing"

// valuesNeedPlainInsert finds the values that the gated form of an INSERT cannot carry: DEFAULT anywhere,
// and a string literal or NULL among the rows of a multi-row INSERT. Separators inside parentheses and
// quotes do not split values.
func TestValuesNeedPlainInsert(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		segs       []string
		one, rows  bool
		whyOneRows string
	}{
		{[]string{"", ", ", ""}, false, false, "placeholders"},
		{[]string{"", ", now(), lower(", ")"}, false, false, "expressions"},
		{[]string{"", "::int8, ", "::text"}, false, false, "explicit casts"},
		{[]string{"", ", DEFAULT"}, true, true, "DEFAULT"},
		{[]string{" default , ", ""}, true, true, "default"},
		{[]string{"", ", 'x''y'"}, false, true, "a literal"},
		{[]string{"NULL, ", ""}, false, true, "NULL"},
		{[]string{"", ", f('a, DEFAULT', (1, NULL))"}, false, false, "inside a call and a literal"},
		{[]string{"", `, "DEFAULT"`}, false, false, "a quoted identifier"},
		{[]string{"", ", coalesce(", ", 'x')"}, false, false, "a literal inside an expression"},
	} {
		if got := valuesNeedPlainInsert(lexerFor("postgres"), c.segs, false); got != c.one {
			t.Errorf("%s: one row = %v", c.whyOneRows, got)
		}
		if got := valuesNeedPlainInsert(lexerFor("postgres"), c.segs, true); got != c.rows {
			t.Errorf("%s: rows = %v", c.whyOneRows, got)
		}
	}
}
