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

// leadingWord returns the first word of sql, past white space, comments and opening parentheses, and what
// follows it: a keyword or identifier as written, or a double-quoted identifier without its quotes. word is
// "" when sql starts with anything else, or with nothing that can be told (LeadingCommand).
func leadingWord(sql string) (word, rest string) {
	for {
		sql = LeadingCommand(sql)
		if !strings.HasPrefix(sql, "(") {
			break
		}
		sql = sql[1:]
	}
	if strings.HasPrefix(sql, `"`) {
		end := strings.IndexByte(sql[1:], '"')
		if end < 0 {
			return "", ""
		}
		return sql[1 : 1+end], sql[2+end:]
	}
	n := 0
	for n < len(sql) && isWordByte(sql[n]) {
		n++
	}
	return sql[:n], sql[n:]
}

// isWordByte reports whether c may be part of an unquoted keyword or identifier (any non-ASCII byte may).
func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || ('0' <= c && c <= '9') || ('a' <= c|0x20 && c|0x20 <= 'z')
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
