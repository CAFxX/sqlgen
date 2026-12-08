package genrt

import "strings"

// sqlSpace is the white space of PostgreSQL's and CockroachDB's lexers.
const sqlSpace = " \t\r\n\f\v"

// LeadingCommand returns what follows the white space and comments sql starts with (PostgreSQL and
// CockroachDB syntax: `--` to the end of the line, nested `/* */`), "" when that is nothing or cannot be
// told.
func LeadingCommand(sql string) string {
	sql, _ = skipSpace(sql)
	return sql
}

// skipSpace returns what follows the white space and comments sql starts with; ok is false, with "", when a
// comment does not end or cannot be told to (a CR alone ends a `--` comment on PostgreSQL, not on
// CockroachDB).
func skipSpace(sql string) (rest string, ok bool) {
	for {
		sql = strings.TrimLeft(sql, sqlSpace)
		switch {
		case strings.HasPrefix(sql, "--"):
			end := strings.IndexAny(sql, "\r\n")
			if end < 0 || sql[end] == '\r' && !strings.HasPrefix(sql[end+1:], "\n") {
				return "", false
			}
			sql = sql[end+1:]
		case strings.HasPrefix(sql, "/*"):
			var closed bool
			if sql, closed = afterBlockComment(sql); !closed {
				return "", false
			}
		default:
			return sql, true
		}
	}
}

// leadingWord returns the first word of sql, past white space, comments and opening parentheses, and what
// follows it: a keyword or identifier as written, or a double-quoted identifier without its quotes. word is
// "" when sql starts with anything else; ok is false when sql starts with something that cannot be told (a
// comment or a quoted identifier that does not end, see skipSpace).
func leadingWord(sql string) (word, rest string, ok bool) {
	for {
		if sql, ok = skipSpace(sql); !ok {
			return "", "", false
		}
		if !strings.HasPrefix(sql, "(") {
			break
		}
		sql = sql[1:]
	}
	if strings.HasPrefix(sql, `"`) {
		end := strings.IndexByte(sql[1:], '"')
		if end < 0 {
			return "", "", false
		}
		return sql[1 : 1+end], sql[2+end:], true
	}
	n := 0
	for n < len(sql) && isWordByte(sql[n]) {
		n++
	}
	return sql[:n], sql[n:], true
}

// isWordByte reports whether c may be part of an unquoted keyword or identifier (any non-ASCII byte may).
func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || ('0' <= c && c <= '9') || ('a' <= c|0x20 && c|0x20 <= 'z')
}

// afterBlockComment returns what follows the block comment sql starts with; closed is false when it does not
// end. Block comments nest.
func afterBlockComment(sql string) (rest string, closed bool) {
	for depth, i := 0, 0; i+1 < len(sql); i++ {
		switch sql[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return sql[i+1:], true
			}
		}
	}
	return "", false
}
