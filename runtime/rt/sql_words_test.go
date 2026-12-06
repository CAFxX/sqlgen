package rt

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
	} {
		if got := LeadingCommand(tc.sql); got != tc.want {
			t.Errorf("LeadingCommand(%q) = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
