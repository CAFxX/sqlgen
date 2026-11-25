package sqlgen

import (
	"slices"
	"strings"

	"github.com/CAFxX/sqlgen/runtime"
)

// sqlTok is a token of the lexer of ordinalOrder: a word (identifier or keyword, lower-cased in low), a
// quoted identifier, a string, a number or one punctuation byte; depth is the parenthesis depth it sits at.
type sqlTok struct {
	start, end int
	low        string
	quoted     bool // "..." / `...` identifier
	other      bool // a string literal, a comment or anything this lexer does not classify
	depth      int
}

// lexSQL splits s into tokens, starting at parenthesis depth 0. ok is false when s holds something the
// callers must not reason about (a comment, an escape string, an unterminated quote, unbalanced parentheses).
func lexSQL(s string) (toks []sqlTok, ok bool) {
	toks, depth, ok := lexSQLAt(s, 0)
	return toks, ok && depth == 0
}

// lexSQLAt is lexSQL for a segment that starts at parenthesis depth (a slot may sit inside parentheses);
// it returns the depth at the end of s.
func lexSQLAt(s string, depth int) (toks []sqlTok, end int, ok bool) {
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case isSpaceByte(c):
			i++
		case c == '-' && i+1 < len(s) && s[i+1] == '-', c == '/' && i+1 < len(s) && s[i+1] == '*':
			return nil, depth, false
		case c == '\'' || c == '"' || c == '`':
			if c == '\'' && i > 0 && (s[i-1] == 'e' || s[i-1] == 'E') {
				return nil, depth, false // E'...' (backslash escapes)
			}
			j := i + 1
			for ; j < len(s); j++ {
				if s[j] == c {
					if j+1 < len(s) && s[j+1] == c {
						j++
						continue
					}
					break
				}
			}
			if j >= len(s) {
				return nil, depth, false
			}
			toks = append(toks, sqlTok{start: i, end: j + 1, quoted: c != '\'', other: c == '\'', depth: depth})
			i = j + 1
		case c == '$':
			return nil, depth, false // a dollar-quoted string or a placeholder: not reasoned about
		case isIdentStartByte(c):
			j := i + 1
			for j < len(s) && isIdentContByte(s[j]) {
				j++
			}
			toks = append(toks, sqlTok{start: i, end: j, low: strings.ToLower(s[i:j]), depth: depth})
			i = j
		case c >= '0' && c <= '9':
			j := i + 1
			for j < len(s) && (isIdentContByte(s[j]) || s[j] == '.') {
				j++
			}
			toks = append(toks, sqlTok{start: i, end: j, other: true, depth: depth})
			i = j
		default:
			if c == ')' {
				if depth--; depth < 0 {
					return nil, depth, false
				}
			}
			toks = append(toks, sqlTok{start: i, end: i + 1, other: true, depth: depth})
			if c == '(' {
				depth++
			}
			i++
		}
	}
	return toks, depth, true
}

// ordinalClauseEnd lists the words that end a top-level ORDER BY.
var ordinalClauseEnd = map[string]bool{"limit": true, "offset": true, "fetch": true, "for": true}

// startsClauseEnd reports whether the statement continues, from segment k of blk, with a clause that ends
// an ORDER BY (or, when canEnd, ends there), so that the ORDER BY that reached the end of segment k-1 is
// complete. An optional block must start with such a clause itself (an empty one would let the text after
// it continue the ORDER BY).
func startsClauseEnd(blk *parsedBlock, k int, canEnd bool) bool {
	if k >= len(blk.Segments) {
		return canEnd
	}
	if strings.TrimSpace(blk.Segments[k]) == "" {
		if k >= len(blk.Slots) {
			return canEnd
		}
		sl := blk.Slots[k]
		return sl.Kind == runtime.SlotOptBlock && sl.Inner != nil && startsClauseEnd(sl.Inner, 0, false)
	}
	toks, _, _ := lexSQLAt(blk.Segments[k], 0)
	return len(toks) > 0 && (ordinalClauseEnd[toks[0].low] || blk.Segments[k][toks[0].start] == ';')
}

// hasLockingClause reports whether blk, from segment k on (optional blocks included), has a top-level FOR
// (FOR UPDATE / SHARE: PostgreSQL refuses a window function next to it), or text this lexer cannot read.
func hasLockingClause(blk *parsedBlock, k, depth int) bool {
	for ; k < len(blk.Segments); k++ {
		toks, end, ok := lexSQLAt(blk.Segments[k], depth)
		if !ok {
			return true
		}
		depth = end
		for _, t := range toks {
			if t.depth == 0 && (t.low == "for" || t.low == "lock") {
				return true
			}
		}
		if k < len(blk.Slots) && blk.Slots[k].Inner != nil && hasLockingClause(blk.Slots[k].Inner, 0, 0) {
			return true
		}
	}
	return false
}

// ordinalOrder derives the window ORDER BY that numbers the rows of an ordered SELECT in the order of its
// own top-level ORDER BY (see runtime.QueryDescriptor.OrdinalOrder): the static item list, or, for an
// ORDER BY that is one sqlgen.Order directive, the expression of each order column. It returns neither
// when it cannot prove the window equivalent; the wire path then runs the statement sequentially whenever
// it would wrap it.
//
// Inside OVER (...) a name resolves to an input column, while a bare name in the statement's ORDER BY
// resolves to an output column first: such a name is replaced by its output column's expression. An
// ordinal position, a parameter, a window function (OVER cannot nest), anything the lexer cannot read,
// an ORDER BY that is not wholly in the statement's top level, and a locking clause give up. DISTINCT and
// compound statements have no SlotColPreds to put the column at.
func (p *stmtParser) ordinalOrder() (static string, dyn []string) {
	cs := p.cs
	if cs.StmtVerb != runtime.VerbSelect || !cs.TopOrderBy || p.compound || p.selDistinct {
		return "", nil
	}
	blk := &cs.Root
	c := -1
	for i := range blk.Slots {
		if blk.Slots[i].Kind == runtime.SlotColPreds {
			c = i
			break
		}
	}
	if c < 0 {
		return "", nil
	}
	// the top-level ORDER BY after the output columns (a slot may sit inside parentheses: the depth carries
	// over from one segment to the next)
	depth := 0
	for k := c + 1; k < len(blk.Segments); k++ {
		seg := blk.Segments[k]
		toks, end, ok := lexSQLAt(seg, depth)
		if !ok {
			return "", nil
		}
		depth = end
		for j := 0; j+1 < len(toks); j++ {
			if toks[j].depth != 0 || toks[j].low != "order" || toks[j+1].low != "by" {
				continue
			}
			rest := toks[j+2:]
			stop := len(seg)
			terminated := false
			for _, t := range rest {
				if t.depth == 0 && (ordinalClauseEnd[t.low] || seg[t.start] == ';') {
					stop, terminated = t.start, true
					break
				}
			}
			clause := seg[toks[j+1].end:stop]
			// what follows the clause: the rest of this segment, then the slots and segments after it
			after := &parsedBlock{Segments: append([]string{seg[stop:]}, blk.Segments[k+1:]...), Slots: blk.Slots[k:]}
			if hasLockingClause(after, 0, 0) {
				return "", nil
			}
			if !terminated && k < len(blk.Slots) {
				// the clause reaches a slot: one sqlgen.Order directive followed by the end of the clause, or
				// static items followed by an optional LIMIT / OFFSET / FETCH
				sl := blk.Slots[k]
				switch {
				case strings.TrimSpace(clause) == "" && sl.Kind == runtime.SlotOrder && startsClauseEnd(blk, k+1, true):
					return p.ordinalOrderCols()
				case strings.TrimSpace(clause) != "" && sl.Kind == runtime.SlotOptBlock && sl.Inner != nil && startsClauseEnd(sl.Inner, 0, false):
				default:
					return "", nil
				}
			}
			return p.ordinalOrderItems(clause), nil
		}
	}
	return "", nil
}

// ordinalOrderItems rewrites the static item list of an ORDER BY for the window (see ordinalOrder), or
// returns "".
func (p *stmtParser) ordinalOrderItems(clause string) string {
	toks, ok := lexSQL(clause)
	if !ok || len(toks) == 0 {
		return ""
	}
	var out strings.Builder
	itemStart := 0
	keyEnd := -1 // the end of the item's sort key: the first ASC / DESC / NULLS / USING at depth 0
	flush := func(end int) bool {
		if keyEnd < 0 {
			keyEnd = end
		}
		key, ok := p.ordinalKey(strings.TrimSpace(clause[itemStart:keyEnd]))
		if !ok {
			return false
		}
		if out.Len() > 0 {
			out.WriteString(", ")
		}
		out.WriteString(key)
		if mods := strings.TrimSpace(clause[keyEnd:end]); mods != "" {
			out.WriteByte(' ')
			out.WriteString(mods)
		}
		return true
	}
	for _, t := range toks {
		if t.low == "over" {
			return ""
		}
		if t.depth != 0 {
			continue
		}
		switch {
		case clause[t.start] == ',':
			if !flush(t.start) {
				return ""
			}
			itemStart, keyEnd = t.end, -1
		case keyEnd < 0 && (t.low == "asc" || t.low == "desc" || t.low == "nulls" || t.low == "using"):
			keyEnd = t.start
		}
	}
	if !flush(len(clause)) {
		return ""
	}
	return out.String()
}

// ordinalOrderCols returns the window expression of each sqlgen.Order column (see ordinalOrder), or nil.
func (p *stmtParser) ordinalOrderCols() (string, []string) {
	cols := make([]string, len(p.cs.OrderCols))
	for i, oc := range p.cs.OrderCols {
		k, ok := p.ordinalKey(oc.RawRef)
		if !ok {
			return "", nil
		}
		cols[i] = k
	}
	return "", cols
}

// verbatimColExpr reports whether expr, the text of an output column, is that column's whole SQL: one of
// the spliced SelectColExprs, or text of one segment of the statement before its SlotColPreds (an item
// that spans a slot, a parameter or an optional block, has text that is in no single segment).
func (p *stmtParser) verbatimColExpr(expr string) bool {
	if expr == "" {
		return false
	}
	if slices.Contains(p.cs.SelectColExprs, expr) {
		return true
	}
	blk := &p.cs.Root
	for k, seg := range blk.Segments {
		if strings.Contains(seg, expr) {
			return true
		}
		if k < len(blk.Slots) && blk.Slots[k].Kind == runtime.SlotColPreds {
			break
		}
	}
	return false
}

// ordinalKey returns the window form of one ORDER BY sort key: a bare name of an output column becomes
// that column's expression. ok is false for an ordinal position, an empty key, a window function, and an
// output column whose expression is not known exactly (a conditional column, a projection with a slot).
func (p *stmtParser) ordinalKey(key string) (string, bool) {
	toks, ok := lexSQL(key)
	if !ok || len(toks) == 0 {
		return "", false
	}
	for _, t := range toks {
		if t.low == "over" {
			return "", false
		}
	}
	if len(toks) != 1 {
		return key, true // an expression: its names are input columns in both places
	}
	t := toks[0]
	if t.low == "" && !t.quoted {
		return "", false // an ordinal position (or a lone literal / punctuation)
	}
	name := key
	if t.quoted {
		name = key[1 : len(key)-1]
	}
	for _, col := range p.cs.Cols {
		if (t.quoted && col.RawName != name) || (!t.quoted && !strings.EqualFold(col.RawName, name)) {
			continue
		}
		if col.CondFlag != "" || !p.verbatimColExpr(col.SQLExpr) {
			return "", false
		}
		e := resultExpr(col)
		et, ok := lexSQL(e)
		if !ok || len(et) == 0 {
			return "", false
		}
		for _, t := range et {
			if t.low == "over" {
				return "", false
			}
		}
		if len(et) == 1 {
			return e, true
		}
		return "(" + e + ")", true
	}
	return key, true
}
