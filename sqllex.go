package sqlgen

import (
	"errors"
	"fmt"
	"strings"
)

// sqlLexer is the one reading of SQL text that every lexical analysis of the generator goes through: where
// a comment, a string literal or a quoted identifier starts and ends, as the target server reads it. Every
// scan that must not look inside those (placeholders, conditions, chunk decomposition, WITH hoisting, sort
// keys, positional references, ...) asks token at each byte and skips what it returns.
//
// A text whose token boundaries depend on server settings or version is refused (token returns an error),
// so that no setting can make the server see a parameter where sqlgen saw text, or text where it saw a
// parameter:
//
//   - MySQL / MariaDB / TiDB: a '...' or "..." string that ends at a different place without backslash
//     escapes (sql_mode NO_BACKSLASH_ESCAPES; "..." is an identifier with ANSI_QUOTES); an executable
//     comment (/*! */, /*M! */, /*T! */) or optimizer hint (/*+ */) that holds quotes, comments, a
//     backslash or a parameter (its text is SQL to some servers and a comment to others).
//   - PostgreSQL / CockroachDB: a standard '...' string that ends at a different place when
//     standard_conforming_strings is off (write it E'...' instead), and a dollar-quoted string glued to a
//     number (the reading depends on the version).
type sqlLexer struct{ fam lexFamily }

type lexFamily uint8

const (
	lexPostgres lexFamily = iota // postgres, cockroachdb
	lexMySQL                     // mysql, mariadb (and TiDB, which uses the mysql dialect)
	lexSQLite
)

// tokKind is the kind of token sqlLexer.token found.
type tokKind uint8

const (
	tokNone        tokKind = iota // no comment, string or quoted identifier starts here
	tokComment                    // a line or block comment (MySQL's executable comments included)
	tokString                     // a string literal: '...', E'...', $tag$...$tag$, MySQL "..."
	tokQuotedIdent                // a quoted identifier: "...", `...`, SQLite [...]
)

// lexerFor returns the lexer of a dialect name of sqlgen.yaml. An unknown name (only the internal fuzz
// tests compile without a dialect) reads as PostgreSQL.
func lexerFor(family string) sqlLexer {
	switch family {
	case "mysql", "mariadb":
		return sqlLexer{lexMySQL}
	case "sqlite":
		return sqlLexer{lexSQLite}
	}
	return sqlLexer{lexPostgres}
}

// errUnclosed is wrapped by the error of a token that does not end before the text does.
var errUnclosed = errors.New("unclosed")

// skip returns the end of the comment, string literal or quoted identifier that starts at s[i], or i when
// none does. It is token for scans of text that the statement parser has already accepted: an unclosed
// token runs to the end of s, and an ambiguous one reads as the server's default settings do.
func (lx sqlLexer) skip(s string, i int) int {
	end, _, _ := lx.token(s, i)
	return end
}

// isComment reports whether a comment starts at s[i].
func (lx sqlLexer) isComment(s string, i int) bool {
	_, k, _ := lx.token(s, i)
	return k == tokComment
}

// token returns the end and kind of the comment, string literal or quoted identifier that starts at s[i]
// (end == i and tokNone when none does). The error reports a token that is not closed (end is then
// len(s)) or one whose end depends on server settings (end is then where the default settings end it).
func (lx sqlLexer) token(s string, i int) (int, tokKind, error) {
	c := s[i]
	switch {
	case c == '-' && strings.HasPrefix(s[i:], "--"):
		if lx.fam == lexMySQL && i+2 < len(s) && !isMySQLBlankOrControl(s[i+2]) {
			return i, tokNone, nil // MySQL: "--" starts a comment only before a blank or a control character
		}
		if lx.fam == lexMySQL && i+2 < len(s) && s[i+2] != ' ' && strings.IndexByte("\t\n\v\f\r", s[i+2]) < 0 {
			// TiDB reads "--" before any other control character as an operator.
			return lx.lineEnd(s, i), tokComment, fmt.Errorf("\"--\" is followed by the control character %q, which makes it a comment on MySQL and MariaDB but not on TiDB. Put a space after it", s[i+2])
		}
		end := lx.lineEnd(s, i)
		if lx.fam == lexPostgres && end < len(s) && s[end] == '\r' && (end+1 == len(s) || s[end+1] != '\n') {
			// PostgreSQL ends the comment at a lone carriage return, CockroachDB runs it to the line feed.
			return end, tokComment, fmt.Errorf("a line comment holds a carriage return that is not followed by a line feed (%s): PostgreSQL ends the comment there, CockroachDB does not. End the line with a line feed", excerpt(s, i))
		}
		return end, tokComment, nil
	case c == '#' && lx.fam == lexMySQL:
		return lx.lineEnd(s, i), tokComment, nil
	case c == '/' && strings.HasPrefix(s[i:], "/*"):
		return lx.blockComment(s, i)
	case c == '\'':
		return lx.quote(s, i)
	case c == '"':
		end, err := lx.quoteEnd(s, i, lx.fam == lexMySQL)
		if lx.fam == lexMySQL {
			return end, tokString, err // ANSI_QUOTES makes it an identifier: quoteEnd checks that both end alike
		}
		return end, tokQuotedIdent, err
	case c == '`':
		end, err := lx.quoteEnd(s, i, false)
		return end, tokQuotedIdent, err
	case c == '[' && lx.fam == lexSQLite:
		k := strings.IndexByte(s[i+1:], ']')
		if k < 0 {
			return len(s), tokQuotedIdent, fmt.Errorf("%w bracket-quoted identifier", errUnclosed)
		}
		return i + k + 2, tokQuotedIdent, nil
	case c == '$' && lx.fam == lexPostgres:
		return lx.dollar(s, i)
	}
	return i, tokNone, nil
}

// lineEnd returns the end of the line comment at s[i]: the line break, which is not part of it.
// PostgreSQL also ends one at a carriage return.
func (lx sqlLexer) lineEnd(s string, i int) int {
	stop := "\n"
	if lx.fam == lexPostgres {
		stop = "\n\r"
	}
	if k := strings.IndexAny(s[i:], stop); k >= 0 {
		return i + k
	}
	return len(s)
}

// isMySQLBlankOrControl: the bytes after "--" that make it a comment on MySQL (a blank or a control
// character).
func isMySQLBlankOrControl(b byte) bool { return b <= ' ' || b == 0x7f }

// blockComment reads the block comment at s[i] ("/*").
func (lx sqlLexer) blockComment(s string, i int) (int, tokKind, error) {
	unclosed := fmt.Errorf("%w block comment", errUnclosed)
	if lx.fam == lexPostgres { // PostgreSQL and CockroachDB nest block comments
		depth := 0
		for j := i; j+1 < len(s); {
			switch {
			case s[j] == '/' && s[j+1] == '*':
				depth++
				j += 2
			case s[j] == '*' && s[j+1] == '/':
				depth--
				j += 2
				if depth == 0 {
					return j, tokComment, nil
				}
			default:
				j++
			}
		}
		return len(s), tokComment, unclosed
	}
	k := strings.Index(s[i+2:], "*/")
	if k < 0 {
		return len(s), tokComment, unclosed
	}
	end := i + 2 + k + 2
	if lx.fam == lexMySQL {
		if body, ok := mysqlExecutableBody(s[i+2 : end-2]); ok {
			if err := checkExecutableComment(body); err != nil {
				return end, tokComment, fmt.Errorf("the comment %s: %w", s[i:end], err)
			}
		}
	}
	return end, tokComment, nil
}

// mysqlExecutableBody returns the text of a MySQL-family comment that some server reads as SQL: /*!...*/
// (MySQL, MariaDB), /*M!...*/ (MariaDB), /*T!...*/ (TiDB), or an optimizer hint /*+...*/.
func mysqlExecutableBody(body string) (string, bool) {
	switch {
	case strings.HasPrefix(body, "!"), strings.HasPrefix(body, "+"):
		return body[1:], true
	case strings.HasPrefix(body, "M!"), strings.HasPrefix(body, "T!"):
		return body[2:], true
	}
	return "", false
}

// checkExecutableComment refuses the text of an executable comment or hint whose reading would depend on
// the server: one server executes it, another skips it as a comment, and they would end it at different
// places if it held a quote, a comment or a backslash. A parameter there would be bound by one and not by
// the other. `...` identifiers are fine as long as they are closed inside the comment.
func checkExecutableComment(body string) error {
	for j := 0; j < len(body); j++ {
		switch c := body[j]; {
		case c == '`':
			k := strings.IndexByte(body[j+1:], '`')
			if k < 0 {
				return errors.New("an executable comment or optimizer hint has a `quoted` identifier that is not closed inside it")
			}
			j += k + 1
		case c == '\'' || c == '"' || c == '\\' || c == '#' || strings.HasPrefix(body[j:], "--") || strings.HasPrefix(body[j:], "/*"):
			return fmt.Errorf("an executable comment or optimizer hint that contains %q is read differently by different servers and versions; move what it says out of the comment, or write it without quotes and comments", body[j:j+1])
		case c == '?' || c == ':' && j+1 < len(body) && (isIdentStartByte(body[j+1]) || body[j+1] >= '0' && body[j+1] <= '9'):
			return errors.New("an executable comment or optimizer hint cannot hold a parameter: some servers run it as SQL and others skip it, so the number of parameters would depend on the server; write the parameter outside the comment")
		}
	}
	return nil
}

// quote reads the '...' string at s[i].
func (lx sqlLexer) quote(s string, i int) (int, tokKind, error) {
	switch lx.fam {
	case lexMySQL:
		end, err := lx.quoteEnd(s, i, true)
		return end, tokString, err
	case lexPostgres:
		if pgEscapeStringPrefix(s, i) {
			end := quoteScan(s, i, true)
			if end < 0 {
				return len(s), tokString, fmt.Errorf("%w E'...' string literal", errUnclosed)
			}
			return end, tokString, nil
		}
		end, err := lx.quoteEnd(s, i, true)
		return end, tokString, err
	}
	end, err := lx.quoteEnd(s, i, false)
	return end, tokString, err
}

// quoteEnd returns the end of the quoted text at s[i], where a doubled quote stands for one. With
// ambiguous, a backslash escapes the next byte under some server setting (MySQL's default sql_mode,
// PostgreSQL with standard_conforming_strings off), and the two readings must end the text at the same
// place.
func (lx sqlLexer) quoteEnd(s string, i int, ambiguous bool) (int, error) {
	end := quoteScan(s, i, false)
	if ambiguous {
		if alt := quoteScan(s, i, true); alt != end {
			if lx.fam == lexMySQL {
				end = alt // MySQL's default: backslash escapes on
			}
			if end < 0 {
				end = len(s)
			}
			if lx.fam == lexMySQL {
				return end, fmt.Errorf("the quoted text starting at %s ends at a different place depending on the server's sql_mode (NO_BACKSLASH_ESCAPES, ANSI_QUOTES): a backslash before a quote escapes it only by default; write the literal without a backslash before a quote (a quote is written doubled: 'it''s'), or bind the value as a parameter", excerpt(s, i))
			}
			return end, fmt.Errorf("the string literal starting at %s ends at a different place when standard_conforming_strings is off (a backslash then escapes the quote that follows it): write it as an escape string E'...' (with \\\\ for a backslash), or bind the value as a parameter", excerpt(s, i))
		}
	}
	if end < 0 {
		what := map[byte]string{'\'': "string literal", '"': "quoted identifier", '`': "backtick-quoted identifier"}[s[i]]
		if lx.fam == lexMySQL && s[i] == '"' {
			what = "double-quoted string"
		}
		return len(s), fmt.Errorf("%w %s", errUnclosed, what)
	}
	return end, nil
}

// quoteScan returns the end of the text quoted by s[i] (a doubled quote stands for one; with backslash, a
// backslash escapes the next byte), or -1 when it is not closed.
func quoteScan(s string, i int, backslash bool) int {
	q := s[i]
	for j := i + 1; j < len(s); j++ {
		switch {
		case s[j] == '\\' && backslash:
			j++
		case s[j] == q && j+1 < len(s) && s[j+1] == q:
			j++
		case s[j] == q:
			return j + 1
		}
	}
	return -1
}

// excerpt is a short quote of s from i, for error messages.
func excerpt(s string, i int) string {
	t := s[i:]
	if len(t) > 24 {
		t = t[:24] + "..."
	}
	return fmt.Sprintf("%q", t)
}

// isPGIdentCont reports whether b continues a PostgreSQL identifier (letters, digits, '_', '$' and every
// byte of a multi-byte character).
func isPGIdentCont(b byte) bool { return isIdentContByte(b) || b == '$' || b >= 0x80 }

// isSQLiteIdChar reports whether b continues an SQLite identifier or parameter name (letters, digits, '_',
// '$' and every byte of a multi-byte character).
func isSQLiteIdChar(b byte) bool { return isIdentContByte(b) || b == '$' || b >= 0x80 }

// pgEscapeStringPrefix reports whether the quote at s[i] opens a PostgreSQL escape string: it follows an
// E (or e) that is a word of its own.
func pgEscapeStringPrefix(s string, i int) bool {
	return i > 0 && (s[i-1] == 'e' || s[i-1] == 'E') && (i == 1 || !isPGIdentCont(s[i-2]))
}

// dollar reads a PostgreSQL dollar-quoted string ($$...$$, $tag$...$tag$) at s[i], if one starts there.
func (lx sqlLexer) dollar(s string, i int) (int, tokKind, error) {
	tag, ok := dollarTag(s, i)
	if !ok {
		return i, tokNone, nil
	}
	if i > 0 && isPGIdentCont(s[i-1]) {
		// Inside a word: an identifier (a$b$) goes on, but after a number the server's reading depends on
		// its version. The walk back to the start of the word is bounded (a word may hold many $), and a
		// longer word is refused as if it started with a number.
		const maxWalk = 64
		k := i
		for k > 0 && i-k < maxWalk && isPGIdentCont(s[k-1]) {
			k--
		}
		if k > 0 && isPGIdentCont(s[k-1]) {
			return i, tokNone, fmt.Errorf("the dollar-quoted string at %s follows a word of more than %d characters without a space, which sqlgen does not read: put a space before it", excerpt(s, i), maxWalk)
		}
		if s[k] >= '0' && s[k] <= '9' || s[k] == '$' {
			return i, tokNone, fmt.Errorf("the dollar-quoted string at %s follows %q without a space, which servers read differently: put a space before it", excerpt(s, i), s[k:i])
		}
		return i, tokNone, nil
	}
	k := strings.Index(s[i+len(tag):], tag)
	if k < 0 {
		return len(s), tokString, fmt.Errorf("%w dollar-quoted string %s", errUnclosed, tag)
	}
	return i + 2*len(tag) + k, tokString, nil
}

// dollarTag returns the opening $tag$ (or $$) at s[i]: a tag starts with a letter, '_' or a non-ASCII byte
// and goes on with those and digits.
func dollarTag(s string, i int) (string, bool) {
	j := i + 1
	if j < len(s) && (isIdentStartByte(s[j]) || s[j] >= 0x80) {
		for j < len(s) && (isIdentContByte(s[j]) || s[j] >= 0x80) {
			j++
		}
	}
	if j < len(s) && s[j] == '$' {
		return s[i : j+1], true
	}
	return "", false
}

// endsInLineComment reports whether s ends inside a line comment: text written after it would be in the
// comment.
func (lx sqlLexer) endsInLineComment(s string) bool {
	for i := 0; i < len(s); {
		end, kind, _ := lx.token(s, i)
		if kind == tokComment && end == len(s) && s[i] != '/' {
			return true
		}
		i = max(end, i+1)
	}
	return false
}

// skipBlank returns the offset of the first byte of s[i:] that is neither white space nor in a comment.
func (lx sqlLexer) skipBlank(s string, i int) int {
	for i < len(s) {
		if isSpaceByte(s[i]) {
			i++
		} else if j, k, _ := lx.token(s, i); k == tokComment {
			i = j
		} else {
			break
		}
	}
	return i
}
