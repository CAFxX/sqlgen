package pgxwire

import (
	"errors"
	"strings"
)

// A pipeline reads every result in the text format, where the plain pgx driver reads numbers, times and
// bytea in the binary one, so session settings that change that text matter to it alone. It never changes
// them: that would change what the caller's own SQL does. A batch that returns rows is declined, and runs
// statement by statement, when its results would not be decoded exactly:
//
//   - DateStyle: only ISO output is read. The server reports the setting, so the batch is declined before it
//     is sent.
//   - extra_float_digits: at 0 or below floats are rounded to 15 (6) digits; before PostgreSQL 12 only 3
//     is exact.
//   - bytea_output: hex and escape are read, CockroachDB's base64 is not.
//
// The server does not report the last two: a statement ahead of the batch's own fails it when they do not
// allow exact results, before any of those has run. Only the SET and LOCK statements a batch starts with run
// ahead of it, and declining the batch rolls them back (in a transaction the caller began, to a savepoint taken
// ahead of them; CockroachDB keeps a SET without LOCAL all the same). A mode of the transaction cannot run
// behind a savepoint: there it declines the batch before it is sent (settingsChecks). The same statement closes
// a batch in which a statement that returns rows follows another one, which may have changed a setting in a
// way its text does not show: the batch then fails. What this cannot see is a function that changes a setting
// and puts it back, or changes it inside the very statement whose results are formatted under it.

// checkSettings fails with a division by zero unless the session's results can be read exactly.
const checkSettings = "SELECT 1/(CASE WHEN pg_catalog.current_setting('extra_float_digits')::int >= " +
	"CASE WHEN pg_catalog.current_setting('server_version_num')::int >= 120000 THEN 1 ELSE 3 END " +
	"AND pg_catalog.current_setting('bytea_output') IN ('hex', 'escape') " +
	"AND pg_catalog.current_setting('DateStyle') LIKE 'ISO%' THEN 1 ELSE 0 END) AS s"

const (
	settingsFailed    = "22012" // the SQLSTATE of checkSettings' own failure
	settingsSavepoint = "sqlgen_settings"
	settingsNeeded    = "results are read exactly only with extra_float_digits 1 or higher (3 before PostgreSQL 12), " +
		"bytea_output hex or escape and an ISO DateStyle"
)

var errSettingsChanged = errors.New("pgxwire: a statement of the batch changed a session setting its results are read under: " + settingsNeeded)

// mentionsSetting reports whether the text of a statement names one of those settings.
func mentionsSetting(sql string) bool {
	for i := 0; i < len(sql); i++ {
		var name string
		switch sql[i] | 0x20 {
		case 'b':
			name = "bytea_output"
		case 'd':
			name = "datestyle"
		case 'e':
			name = "extra_float_digits"
		default:
			continue
		}
		if len(sql)-i >= len(name) && strings.EqualFold(sql[i:i+len(name)], name) {
			return true
		}
	}
	return false
}

// leadingCommand returns what follows the white space and comments sql starts with, "" when that is nothing
// or cannot be told.
func leadingCommand(sql string) string {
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

// startsWithWords reports whether sql starts with words (single spaces in words stand for any white space).
func startsWithWords(sql, words string) bool {
	for word := range strings.SplitSeq(words, " ") {
		sql = leadingCommand(sql)
		if len(sql) <= len(word) || !strings.EqualFold(sql[:len(word)], word) || !strings.ContainsRune(" \t\r\n/-", rune(sql[len(word)])) {
			return false
		}
		sql = sql[len(word):]
	}
	return true
}

// setsTransactionMode reports whether sql, a statement that precedes queries, may set a mode of the
// transaction (SET TRANSACTION, SET transaction_isolation, ...), which some servers refuse in a subtransaction.
func setsTransactionMode(sql string) bool {
	return startsWithWords(sql, "SET") && strings.Contains(strings.ToLower(sql), "transaction")
}

// precedesQueries reports whether sql is a statement that may have to run before the transaction's first
// query, which checkSettings would be: SET, and LOCK TABLE (under REPEATABLE READ).
func precedesQueries(sql string) bool {
	return startsWithWords(sql, "SET") || startsWithWords(sql, "LOCK")
}
