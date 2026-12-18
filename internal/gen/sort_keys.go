package gen

import (
	"fmt"
	"slices"
	"strings"

	"github.com/CAFxX/sqlgen/genrt"
)

// sqlTok is a token of the lexer of sortKeys: a word (identifier or keyword, lower-cased in low), a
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
func lexSQL(lx sqlLexer, s string) (toks []sqlTok, ok bool) {
	toks, depth, ok := lexSQLAt(lx, s, 0)
	return toks, ok && depth == 0
}

// lexSQLAt is lexSQL for a segment that starts at parenthesis depth (a slot may sit inside parentheses);
// it returns the depth at the end of s.
func lexSQLAt(lx sqlLexer, s string, depth int) (toks []sqlTok, end int, ok bool) {
	for i := 0; i < len(s); {
		c := s[i]
		if j, kind, err := lx.token(s, i); err != nil || kind == tokComment {
			return nil, depth, false
		} else if kind != tokNone {
			if c == '$' || c == '\'' && lx.fam == lexPostgres && pgEscapeStringPrefix(s, i) {
				return nil, depth, false // a dollar-quoted or an escape string: not reasoned about
			}
			toks = append(toks, sqlTok{start: i, end: j, quoted: kind == tokQuotedIdent, other: kind == tokString, depth: depth})
			i = j
			continue
		}
		switch {
		case isSpaceByte(c):
			i++
		case c == '$':
			return nil, depth, false // a placeholder: not reasoned about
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

// sortClauseEnd lists the words that end a top-level ORDER BY.
var sortClauseEnd = map[string]bool{"limit": true, "offset": true, "fetch": true, "for": true}

// startsClauseEnd reports whether the statement continues, from segment k of blk, with a clause that ends
// an ORDER BY (or, when canEnd, ends there), so that the ORDER BY that reached the end of segment k-1 is
// complete. An optional block must start with such a clause itself (an empty one would let the text after
// it continue the ORDER BY).
func startsClauseEnd(lx sqlLexer, blk *parsedBlock, k int, canEnd bool) bool {
	if k >= len(blk.Segments) {
		return canEnd
	}
	if strings.TrimSpace(blk.Segments[k]) == "" {
		if k >= len(blk.Slots) {
			return canEnd
		}
		sl := blk.Slots[k]
		return sl.Kind == genrt.SlotOptBlock && sl.Inner != nil && startsClauseEnd(lx, sl.Inner, 0, false)
	}
	toks, _, _ := lexSQLAt(lx, blk.Segments[k], 0)
	return len(toks) > 0 && sortClauseEnd[toks[0].low]
}

// sortKeys derives the sort keys of an ordered SELECT (see genrt.QueryDescriptor.SortKeys): for a
// static ORDER BY, each item's key and its modifiers (mods has one entry per key); for an ORDER BY that is
// one sqlgen.Order directive, the expression of each order column (mods is nil). It returns no keys when
// it cannot prove them equivalent; the wire path then runs the statement sequentially whenever it would
// wrap it.
//
// In the select list a name resolves to an input column, while a bare name in the statement's ORDER BY
// resolves to an output column first: such a name is replaced by its output column's expression. An
// ordinal position, a parameter, anything the lexer cannot read, and an ORDER BY that is not wholly in the
// statement's top level give up. DISTINCT and compound statements have no SlotColPreds to put the keys at.
func (p *stmtParser) sortKeys() (keys, mods []string) {
	cs := p.cs
	if cs.StmtVerb != genrt.VerbSelect || !cs.TopOrderBy || p.compound || p.selDistinct {
		return nil, nil
	}
	blk := &cs.Root
	c := -1
	for i := range blk.Slots {
		if blk.Slots[i].Kind == genrt.SlotColPreds {
			c = i
			break
		}
	}
	if c < 0 {
		return nil, nil
	}
	// the top-level ORDER BY after the output columns (a slot may sit inside parentheses: the depth carries
	// over from one segment to the next)
	depth := 0
	for k := c + 1; k < len(blk.Segments); k++ {
		seg := blk.Segments[k]
		toks, end, ok := lexSQLAt(p.lx, seg, depth)
		if !ok {
			return nil, nil
		}
		depth = end
		for j := 0; j+1 < len(toks); j++ {
			if toks[j].depth != 0 || toks[j].low != "order" || toks[j+1].low != "by" {
				continue
			}
			stop := len(seg)
			terminated := false
			for _, t := range toks[j+2:] {
				if t.depth == 0 && sortClauseEnd[t.low] {
					stop, terminated = t.start, true
					break
				}
			}
			clause := seg[toks[j+1].end:stop]
			if !terminated && k < len(blk.Slots) {
				// the clause reaches a slot: one sqlgen.Order directive followed by the end of the clause, or
				// static items followed by an optional LIMIT / OFFSET / FETCH / FOR
				sl := blk.Slots[k]
				switch {
				case strings.TrimSpace(clause) == "" && sl.Kind == genrt.SlotOrder && startsClauseEnd(p.lx, blk, k+1, true):
					return p.sortKeyCols(), nil
				case strings.TrimSpace(clause) != "" && sl.Kind == genrt.SlotOptBlock && sl.Inner != nil && startsClauseEnd(p.lx, sl.Inner, 0, false):
				default:
					return nil, nil
				}
			}
			return p.sortKeyItems(clause)
		}
	}
	return nil, nil
}

// sortKeyItems splits the static item list of an ORDER BY into keys and modifiers (see sortKeys), or
// returns none.
func (p *stmtParser) sortKeyItems(clause string) (keys, mods []string) {
	toks, ok := lexSQL(p.lx, clause)
	if !ok {
		return nil, nil
	}
	itemStart := 0
	keyEnd := -1 // the end of the item's sort key: the first ASC / DESC / NULLS / USING at depth 0
	flush := func(end int) bool {
		if keyEnd < 0 {
			keyEnd = end
		}
		key, ok := p.sortKey(strings.TrimSpace(clause[itemStart:keyEnd]))
		if !ok {
			return false
		}
		keys = append(keys, key)
		mods = append(mods, strings.Join(strings.Fields(clause[keyEnd:end]), " "))
		return true
	}
	for _, t := range toks {
		if t.depth != 0 {
			continue
		}
		switch {
		case clause[t.start] == ',':
			if !flush(t.start) {
				return nil, nil
			}
			itemStart, keyEnd = t.end, -1
		case keyEnd < 0 && (t.low == "asc" || t.low == "desc" || t.low == "nulls" || t.low == "using"):
			keyEnd = t.start
		}
	}
	if !flush(len(clause)) {
		return nil, nil
	}
	return keys, mods
}

// sortKeyCols returns the select-list expression of the column each sqlgen.Order column matched (see sortKeys),
// or nil.
func (p *stmtParser) sortKeyCols() []string {
	keys := make([]string, len(p.cs.OrderCols))
	for i, oc := range p.cs.OrderCols {
		k, ok := p.colSortExpr(p.cs.Cols[oc.ColIdx])
		if !ok {
			return nil
		}
		keys[i] = k
	}
	return keys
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
		if k < len(blk.Slots) && blk.Slots[k].Kind == genrt.SlotColPreds {
			break
		}
	}
	return false
}

// sortKey returns the select-list form of one ORDER BY sort key: a bare name of an output column becomes
// that column's expression. ok is false for an ordinal position, an empty key, and an output column whose
// expression is not known exactly (a conditional column, a projection with a slot).
func (p *stmtParser) sortKey(key string) (string, bool) {
	toks, ok := lexSQL(p.lx, key)
	if !ok || len(toks) == 0 {
		return "", false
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
		return p.colSortExpr(col)
	}
	return key, true
}

// colSortExpr returns the select-list expression of an output column as one sort key or operand, parenthesized
// unless it is one token. ok is false for a conditional column and one whose expression is not known exactly (it
// spans a parameter, an optional block or a slot, or is text the lexer does not read).
func (p *stmtParser) colSortExpr(col colDef) (string, bool) {
	if col.CondBlock != "" || !p.verbatimColExpr(col.SQLExpr) {
		return "", false
	}
	e := resultExpr(col)
	et, ok := lexSQL(p.lx, e)
	if !ok || len(et) == 0 {
		return "", false
	}
	if len(et) == 1 {
		return e, true
	}
	return "(" + e + ")", true
}

// seekExprs returns the SQL the keyset predicate (sqlgen.Seek) compares for each sqlgen.Order column: the
// select-list expression of the output column it matched (OrderCols[i].ColIdx, the column the cursor reads), never
// a re-reading of the name as listed. A WHERE clause cannot read an output alias (WHERE listing_id > $1 with
// "l.id AS listing_id" fails), and a bare name that is a real column of two joined tables is ambiguous there, so the
// expression is written out, parenthesized when it is not a plain (qualified) name. It fails, on every engine, for
// an alias of an expression the generator cannot repeat (one that holds a parameter, an optional block or text it
// does not read): writing the alias instead is not sound, because only SQLite reads an output alias in WHERE, and
// only when no table in FROM has a column of that name; when one has, the predicate compares that column while
// ORDER BY sorts by the alias, and pages skip or repeat rows (bug H17).
func (p *stmtParser) seekExprs() ([]string, error) {
	exprs := make([]string, len(p.cs.OrderCols))
	for i, oc := range p.cs.OrderCols {
		e, ok := p.colSortExpr(p.cs.Cols[oc.ColIdx])
		if !ok {
			return nil, fmt.Errorf("statement %s: sqlgen.Order column %q is the alias of an expression the generator cannot repeat in the keyset predicate of sqlgen.Seek (it holds a parameter, an optional block or text it does not read), and a WHERE clause cannot read an output alias (SQLite compares a table column of that name instead, when there is one); select the expression from a derived table under that name and put sqlgen.Seek outside it (SELECT ... FROM (SELECT ..., <expression> AS %s FROM ...) AS d WHERE :after:sqlgen.Seek ...), or order by a plain column", p.spec.Name, oc.RawRef, oc.RawRef)
		}
		exprs[i] = parenthesizeSeekExpr(p.lx, e)
	}
	return exprs, nil
}

// orderSQL returns what ORDER BY writes for each sqlgen.Order column: the name as the statement lists it, except
// for an output column that is a plain qualified column without an alias ("a.grp"): its output name (grp) is
// ambiguous for SQLite when another joined table has a column of that name, and the qualified name cannot be
// (a compound statement only accepts output names, and keeps them).
func (p *stmtParser) orderSQL() []string {
	out := make([]string, len(p.cs.OrderCols))
	for i, oc := range p.cs.OrderCols {
		out[i] = oc.RawRef
		col := p.cs.Cols[oc.ColIdx]
		if e := resultExpr(col); !p.compound && strings.Contains(e, ".") && isPlainName(p.lx, e) && strings.TrimSpace(col.SQLExpr) == e && p.verbatimColExpr(col.SQLExpr) {
			out[i] = e
		}
	}
	return out
}

// parenthesizeSeekExpr returns e as one operand of a comparison: a (qualified, optionally quoted) name as it is,
// anything else in exactly one pair of parentheses.
func parenthesizeSeekExpr(lx sqlLexer, e string) string {
	e = strings.TrimSpace(e)
	for {
		inner, ok := unwrapParens(lx, e)
		if !ok {
			break
		}
		e = inner
	}
	if isPlainName(lx, e) {
		return e
	}
	if lx.endsInLineComment(e) {
		e += "\n" // the closing parenthesis must not be in the comment
	}
	return "(" + e + ")"
}

// unwrapParens returns what e holds when e is wholly one parenthesized group ("(a + b)", not "(a) + (b)").
func unwrapParens(lx sqlLexer, e string) (string, bool) {
	toks, ok := lexSQL(lx, e)
	if !ok || len(toks) < 2 || e[toks[0].start] != '(' || !toks[0].other || e[toks[len(toks)-1].start] != ')' || !toks[len(toks)-1].other {
		return "", false
	}
	for _, t := range toks[1 : len(toks)-1] {
		if t.depth == 0 {
			return "", false // the first group closed before the end
		}
	}
	return strings.TrimSpace(e[toks[0].end:toks[len(toks)-1].start]), true
}

// isPlainName reports whether e is identifiers (bare or quoted) separated by dots: name, t.name, s.t.name.
func isPlainName(lx sqlLexer, e string) bool {
	toks, ok := lexSQL(lx, e)
	if !ok || len(toks) == 0 || len(toks)%2 == 0 {
		return false
	}
	for i, t := range toks {
		if i%2 == 0 {
			if !t.quoted && t.low == "" { // a literal, a number or punctuation
				return false
			}
		} else if !t.other || e[t.start] != '.' {
			return false
		}
	}
	return true
}
