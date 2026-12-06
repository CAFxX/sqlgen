package rt

import "strings"

// LeadingCommand returns what follows the white space and comments sql starts with (PostgreSQL and
// CockroachDB syntax: `--` to the end of the line, nested `/* */`), "" when that is nothing or cannot be
// told.
func LeadingCommand(sql string) string {
	for {
		sql = strings.TrimLeft(sql, " \t\r\n")
		switch {
		case strings.HasPrefix(sql, "--"):
			end := strings.IndexAny(sql, "\r\n")
			if end < 0 || sql[end] == '\r' && !strings.HasPrefix(sql[end+1:], "\n") {
				return "" // a CR alone ends the comment on PostgreSQL, not on CockroachDB
			}
			sql = sql[end+1:]
		case strings.HasPrefix(sql, "/*"):
			sql = afterBlockComment(sql)
		default:
			return sql
		}
	}
}

// afterBlockComment returns what follows the block comment sql starts with, "" when it does not end. Block
// comments nest.
func afterBlockComment(sql string) string {
	for depth, i := 0, 0; i+1 < len(sql); i++ {
		switch sql[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return sql[i+1:]
			}
		}
	}
	return ""
}
