package sqlgen

import "strings"

// withSplit is what the generator knows about a statement that starts with WITH (see analyzeWith): whether a
// CTE of it modifies data, and where its CTE list ends, so that the PostgreSQL single-round-trip wrapper can
// hoist the list instead of nesting the statement in a CTE of its own (PostgreSQL, CockroachDB and YugabyteDB
// accept a data-modifying WITH only at the top level of a statement).
type withSplit struct {
	// dataMod: a CTE of the top-level WITH is an INSERT, UPDATE, DELETE, MERGE or UPSERT.
	dataMod bool
	// hoistable: the list can be cut out of the statement text: seg, end and main are set.
	hoistable bool
	// seg is the index of the segment that holds the end of the CTE list, end the offset in it just after the
	// closing parenthesis of the last CTE, and main the offset of the first token of the statement proper.
	seg, end, main int
}

// analyzeWith reads the top-level WITH clause of the statement text segs (a slot between two segments is an
// opaque token, as in flatSQL). A statement that does not start with WITH yields the zero value.
func analyzeWith(segs []string) withSplit {
	var flat []byte
	bases := make([]int, len(segs))
	for i, s := range segs {
		bases[i] = len(flat)
		flat = append(flat, s...)
		if i < len(segs)-1 {
			flat = append(flat, 0)
		}
	}
	text := string(flat)
	w := withLexer{s: text}
	p := w.skipBlank(0)
	if word, next := w.word(p); word != "with" {
		return withSplit{}
	} else {
		p = w.skipBlank(next)
	}
	if word, next := w.word(p); word == "recursive" {
		p = w.skipBlank(next)
	}

	var res withSplit
	hoistable := true
	for {
		// name [(column, ...)] AS [[NOT] MATERIALIZED] ( body )
		name, next, ok := w.ident(p)
		if !ok {
			return w.unparsed()
		}
		if strings.HasPrefix(strings.ToLower(name), "_sqlgen_") {
			hoistable = false // the wrapper's own CTE names
		}
		p = w.skipBlank(next)
		if p < len(text) && text[p] == '(' {
			end, ok := w.closeParen(p)
			if !ok {
				return w.unparsed()
			}
			p = w.skipBlank(end)
		}
		if word, next := w.word(p); word != "as" {
			return w.unparsed()
		} else {
			p = w.skipBlank(next)
		}
		if word, next := w.word(p); word == "not" {
			p = w.skipBlank(next)
			if word, next = w.word(p); word != "materialized" {
				return w.unparsed()
			}
			p = w.skipBlank(next)
		} else if word == "materialized" {
			p = w.skipBlank(next)
		}
		if p >= len(text) || text[p] != '(' {
			return w.unparsed()
		}
		end, ok := w.closeParen(p)
		if !ok {
			return w.unparsed()
		}
		switch first, _ := w.word(w.skipBlank(p + 1)); first {
		case "insert", "update", "delete", "merge", "upsert":
			res.dataMod = true
		}
		p = w.skipBlank(end)
		if p < len(text) && text[p] == ',' {
			p = w.skipBlank(p + 1)
			continue
		}
		if p >= len(text) || text[p] == 0 {
			hoistable = false // an optional block or a slot among the CTEs, or no statement after them
		} else if first, _ := w.word(p); !statementStart[first] && text[p] != '(' {
			return w.unparsed() // SEARCH ... / CYCLE ... after a CTE, or text this reader does not know
		}
		// The cut: the CTE list ends right after the last closing parenthesis (end), the statement proper
		// starts at p. Both must lie in one segment, so that the runtime can cut the rendered text there.
		segOf := func(pos int) int {
			i := 0
			for i+1 < len(bases) && bases[i+1] <= pos {
				i++
			}
			return i
		}
		if hoistable && segOf(end-1) == segOf(p) {
			seg := segOf(p)
			res.hoistable, res.seg, res.end, res.main = true, seg, end-bases[seg], p-bases[seg]
		}
		return res
	}
}

// statementStart lists the words a statement under a WITH starts with.
var statementStart = map[string]bool{"select": true, "insert": true, "update": true, "delete": true, "merge": true, "upsert": true, "values": true, "table": true}

// withLexer reads SQL text for analyzeWith, with the lexical rules of the statement parser (stmtParser.scanSpan):
// '...' strings, "..." and `...` identifiers, dollar-quoted strings, -- and /* */ comments.
type withLexer struct{ s string }

// unparsed is the result for a WITH clause the reader cannot follow: it is not hoisted, and it is assumed to
// modify data when the text names a data-modifying statement at all.
func (w withLexer) unparsed() withSplit {
	res := withSplit{}
	for i := 0; i < len(w.s); {
		if j := w.skipQuoted(i); j != i {
			i = j
			continue
		}
		if isIdentStartByte(w.s[i]) {
			word, next := w.word(i)
			switch word {
			case "insert", "update", "delete", "merge", "upsert":
				res.dataMod = true
			}
			i = next
			continue
		}
		i++
	}
	return res
}

// skipQuoted returns the end of the string, quoted identifier, dollar-quoted string or comment that starts at
// i, or i when none does.
func (w withLexer) skipQuoted(i int) int {
	s := w.s
	switch c := s[i]; {
	case c == '\'' || c == '"' || c == '`':
		for j := i + 1; j < len(s); j++ {
			if s[j] == c {
				if j+1 < len(s) && s[j+1] == c {
					j++
					continue
				}
				return j + 1
			}
		}
		return len(s)
	case c == '$':
		if tag, ok := matchDollarQuoteTag(s, i); ok {
			if k := strings.Index(s[i+len(tag):], tag); k >= 0 {
				return i + len(tag) + k + len(tag)
			}
			return len(s)
		}
	case c == '-' && strings.HasPrefix(s[i:], "--"):
		if k := strings.IndexByte(s[i:], '\n'); k >= 0 {
			return i + k
		}
		return len(s)
	case c == '/' && strings.HasPrefix(s[i:], "/*"):
		depth := 0 // PostgreSQL nests block comments
		for j := i; j+1 < len(s); {
			switch {
			case s[j] == '/' && s[j+1] == '*':
				depth++
				j += 2
			case s[j] == '*' && s[j+1] == '/':
				depth--
				j += 2
				if depth == 0 {
					return j
				}
			default:
				j++
			}
		}
		return len(s)
	}
	return i
}

// skipBlank skips white space and comments.
func (w withLexer) skipBlank(i int) int {
	for i < len(w.s) {
		if isSpaceByte(w.s[i]) {
			i++
		} else if j := w.skipQuoted(i); j != i && (w.s[i] == '-' || w.s[i] == '/') {
			i = j
		} else {
			break
		}
	}
	return i
}

// word returns the lower-cased bare word at i ("" when there is none) and the offset after it.
func (w withLexer) word(i int) (string, int) {
	if i >= len(w.s) || !isIdentStartByte(w.s[i]) {
		return "", i
	}
	j := i
	for j < len(w.s) && isIdentContByte(w.s[j]) {
		j++
	}
	return strings.ToLower(w.s[i:j]), j
}

// ident returns the identifier at i (a bare word, or a "quoted" one, unquoted) and the offset after it.
func (w withLexer) ident(i int) (string, int, bool) {
	if i < len(w.s) && w.s[i] == '"' {
		end := w.skipQuoted(i)
		if end <= i+1 || w.s[end-1] != '"' {
			return "", i, false
		}
		return strings.ReplaceAll(w.s[i+1:end-1], `""`, `"`), end, true
	}
	word, next := w.word(i)
	return word, next, word != ""
}

// closeParen returns the offset just after the parenthesis that closes the one at i, or false.
func (w withLexer) closeParen(i int) (int, bool) {
	depth := 0
	for j := i; j < len(w.s); {
		if k := w.skipQuoted(j); k != j {
			j = k
			continue
		}
		switch w.s[j] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return j + 1, true
			}
		}
		j++
	}
	return 0, false
}
