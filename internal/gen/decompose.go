package gen

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/CAFxX/sqlgen/genrt"
)

// Decomposability: a statement with one collection parameter may be split into chunks (one statement per
// chunk, results concatenated) only when its result IS the concatenation of the per-chunk results. The
// generator decides this lexically and conservatively; when it cannot be sure, the statement is not
// decomposable and is never chunked (a collection that does not fit one statement is then an error, see
// sqlgen.ErrCollectionTooLarge). The rule (DOCS section 3.2):
//
//   - The collection must be either the VALUES list of a top-level INSERT, or a positive `IN (...)` list
//     that is a whole conjunct of the top-level WHERE clause of a SELECT, UPDATE or DELETE (possibly
//     inside plain parenthesised AND groups). An IN list under NOT, OR, CASE, a comparison, an ON / SET /
//     projection clause, or inside a sub-query, CTE body or derived table is not decomposable.
//   - The top level of the statement (and every boolean group enclosing the IN list) must contain none of:
//     GROUP BY, HAVING, DISTINCT, ORDER BY, LIMIT, OFFSET, FETCH, a window (OVER / WINDOW), a set
//     operation (UNION, INTERSECT, EXCEPT). For an IN list, OR is also rejected at those levels.
//     In a SELECT, sub-queries that do not contain the collection (a scalar sub-query in the projection, an
//     EXISTS in another conjunct, a CTE body) are evaluated independently of the chunking and are ignored.
//   - A statement that writes reads only the rows it writes and its collection (chunkedWriteReads), and changes
//     nothing its collection matches on (chunkedUpdateMovesRows): a later chunk would read the earlier chunks' writes.
//   - Every function call of the select list of a SELECT must be known not to be an aggregate (calls.go).

type dtokKind uint8

const (
	dtWord  dtokKind = iota // keyword or identifier, lowercased
	dtValue                 // literal, bound parameter or user variable (a number keeps its text)
	dtName                  // quoted identifier (in the MySQL family also "..."), as written
	dtOpen                  // (
	dtClose                 // )
	dtComma                 // ,
	dtOp                    // any other punctuation run
	dtColl                  // the chunked collection
)

type dtok struct {
	kind dtokKind
	text string
	raw  string // a word, name or literal as written
	opt  bool   // it stands in an optional block
}

// nonDecomposableWords are the clauses that make a level's result depend on rows outside one chunk.
var nonDecomposableWords = setOf(
	"group", "having", "distinct", "order", "limit", "offset", "fetch", "over", "window", "union", "intersect", "except",
)

// clauseWords end a WHERE conjunct when walking backwards (the first one found must be WHERE).
var clauseWords = setOf(
	"select", "from", "where", "set", "on", "using", "join", "values", "returning", "having", "group", "order", "limit",
	"into", "update", "delete", "insert", "with", "when", "then", "else", "case",
)

// leftOperandBadWords may not appear in the left operand of the IN predicate (they would change its meaning).
var leftOperandBadWords = setOf("not", "case", "when", "then", "else", "end", "exists", "select", "is", "like", "between", "and", "or", "in", "any", "all", "some", "null")

// lexDecomp flattens the root block of a statement into tokens. Optional blocks are inlined (a flag may
// turn them on), the SelectCols projection is replaced by its column expressions, the chunked collection
// becomes a dtColl token, every other placeholder a dtValue, and IS [NOT] DISTINCT FROM one operator
// (distinctFromAsOp).
func lexDecomp(cs *compiledStmt) []dtok {
	var toks []dtok
	var walk func(blk *parsedBlock, root bool)
	walk = func(blk *parsedBlock, root bool) {
		for i, seg := range blk.Segments {
			toks = lexDecompSQL(cs.lx, toks, seg)
			if i >= len(blk.Slots) {
				continue
			}
			sl := blk.Slots[i]
			switch sl.Kind {
			case genrt.SlotSelectCols:
				toks = lexDecompSQL(cs.lx, toks, strings.Join(cs.SelectColExprs, ", "))
			case genrt.SlotOptBlock:
				if sl.Inner != nil {
					n := len(toks)
					walk(sl.Inner, false)
					for k := n; k < len(toks); k++ {
						toks[k].opt = true
					}
				}
			case genrt.SlotSlice, genrt.SlotTupleSlice:
				if root && sl.ParamIdx == cs.BatchParamIdx {
					toks = append(toks, dtok{kind: dtColl})
				} else {
					toks = append(toks, dtok{kind: dtValue})
				}
			case genrt.SlotScalar, genrt.SlotQuery, genrt.SlotSeek:
				toks = append(toks, dtok{kind: dtValue})
			case genrt.SlotOrder:
				toks = append(toks, dtok{kind: dtWord, text: "order"})
			}
		}
	}
	walk(&cs.Root, true)
	return distinctFromAsOp(toks)
}

const opBytes = "+-*/<>=~!@#%^&|:;[]{}"

// numberRx matches the runs starting with a digit that are numbers outside the MySQL family; the engines
// there refuse the others, which are read as names.
var numberRx = regexp.MustCompile(`^([0-9_]+(\.[0-9_]*)?(e[0-9_]*)?|0[xob][0-9a-f_]+)$`)

// The numbers of the MySQL family. One with a point or an exponent ends where that does, whatever follows
// (1.limit and 1e1limit are a number and LIMIT); any other run starting with a digit that is not an integer
// is a name (1e, 1_000, 0X1, 1$f).
var (
	myRealRx    = regexp.MustCompile(`^([0-9]*\.[0-9]*([eE][+-]?[0-9]+)?|[0-9]+[eE][+-]?[0-9]+)`)
	myIntegerRx = regexp.MustCompile(`^([0-9]+|0x[0-9a-fA-F]+|0b[01]+)$`)
)

// qualifierDot reports whether the "." at s[i] of MySQL SQL is written against a name: what follows it is a
// name then, even if it starts with a digit, and otherwise ".5" is a number.
func qualifierDot(s string, i int) bool {
	return i > 0 && s[i] == '.' && (isPGIdentCont(s[i-1]) || s[i-1] == '`' || s[i-1] == '"')
}

// lexNumber returns the end of the run of the MySQL family that starts at s[i] with a digit, or with the "."
// of a number, and whether it is a number (a name otherwise).
func lexNumber(s string, i int) (int, bool) {
	named := i > 0 && qualifierDot(s, i-1)
	if m := myRealRx.FindString(s[i:]); m != "" && !named {
		return i + len(m), true
	}
	j := i + 1
	for j < len(s) && isPGIdentCont(s[j]) {
		j++
	}
	return j, !named && myIntegerRx.MatchString(s[i:j])
}

// lexDecompSQL appends the tokens of a piece of SQL text (comments dropped, literals and quoted
// identifiers as dtValue). What it takes for one token must not hold a keyword or a call that a server reads
// in it.
func lexDecompSQL(lx sqlLexer, toks []dtok, s string) []dtok {
	my := lx.fam == lexMySQL
	for i := 0; i < len(s); {
		c := s[i]
		if end, kind, _ := lx.token(s, i); kind != tokNone {
			switch {
			case kind == tokQuotedIdent || kind == tokString && c == '"':
				toks = append(toks, dtok{kind: dtName, text: s[i:end], raw: s[i:end]})
			case kind == tokString:
				toks = append(toks, dtok{kind: dtValue, raw: s[i:end]})
			}
			i = end
			continue
		}
		word := func(j int) { toks = append(toks, dtok{kind: dtWord, text: strings.ToLower(s[i:j]), raw: s[i:j]}) }
		number := func(j int) { toks = append(toks, dtok{kind: dtValue, text: strings.ToLower(s[i:j]), raw: s[i:j]}) }
		switch {
		case isMySQLBlankOrControl(c): // some engine skips each of these as white space: sum\f(n)
			i++
		case lx.fam == lexSQLite && strings.HasPrefix(s[i:], "\ufeff"): // so does SQLite a byte order mark
			i += len("\ufeff")
		case c == '$' && !my:
			j := i + 1
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			toks = append(toks, dtok{kind: dtValue})
			i = max(j, i+1)
		case c == '@' && my: // a user or system variable, whose name may be a keyword: @from
			j := i + 1
			for j < len(s) && s[j] == '@' {
				j++
			}
			k := j
			for k < len(s) && (isPGIdentCont(s[k]) || s[k] == '.') {
				k++
			}
			if k > j {
				toks = append(toks, dtok{kind: dtValue})
			} else {
				toks = append(toks, dtok{kind: dtOp, text: s[i:j]})
			}
			i = k
		case my && (c >= '0' && c <= '9' || c == '.' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9' && !qualifierDot(s, i)):
			j, ok := lexNumber(s, i)
			if ok {
				number(j)
			} else {
				word(j)
			}
			i = j
		case isIdentStartByte(c) || c >= 0x80 || c == '$':
			j := i + 1
			for j < len(s) && isPGIdentCont(s[j]) {
				j++
			}
			word(j)
			i = j
		case c >= '0' && c <= '9':
			j := i + 1
			// A "." is the number's only after digits that no "." precedes.
			point := len(toks) == 0 || !isDotTok(toks[len(toks)-1])
			for j < len(s) && (isIdentContByte(s[j]) || s[j] == '.' && point && strings.Trim(s[i:j], "0123456789_") == "") {
				j++
			}
			if numberRx.MatchString(strings.ToLower(s[i:j])) {
				number(j)
			} else {
				word(j)
			}
			i = j
		case c == '(':
			toks = append(toks, dtok{kind: dtOpen})
			i++
		case c == ')':
			toks = append(toks, dtok{kind: dtClose})
			i++
		case c == ',':
			toks = append(toks, dtok{kind: dtComma})
			i++
		case c == '?':
			toks = append(toks, dtok{kind: dtValue})
			i++
		case c == '.':
			toks = append(toks, dtok{kind: dtOp, text: "."})
			i++
		default:
			j := i + 1
			for j < len(s) && strings.IndexByte(opBytes, s[j]) >= 0 && !(my && s[j] == '@') {
				if _, kind, _ := lx.token(s, j); kind != tokNone { // a comment, or SQLite's [name]
					break
				}
				j++
			}
			toks = append(toks, dtok{kind: dtOp, text: s[i:j]})
			i = j
		}
	}
	return toks
}

// decomposable reports whether the CanBatch statement cs may be chunked, and if not, why.
func decomposable(cs *compiledStmt) (bool, string) {
	toks := lexDecomp(cs)
	if ok, why := decomposableShape(cs, toks); !ok {
		return false, why
	}
	if cs.readsOnly() {
		return true, ""
	}
	if cs.StmtVerb == genrt.VerbSelect {
		return false, "it has a data-modifying WITH, which would run once per chunk"
	}
	if why := chunkedWriteReads(cs, toks); why != "" {
		return false, why
	}
	if why := chunkedUpdateMovesRows(cs, toks); why != "" {
		return false, why
	}
	return true, ""
}

// chunkedUpdateMovesRows reports why a write may not be chunked although it reads only the rows it writes, or "":
// a MERGE (a later chunk would match the rows the earlier chunks inserted), or an UPDATE that sets a column of
// what its collection matches on (UPDATE t SET k = k + 1 WHERE k IN (...)): a row an earlier chunk changed may then
// match a later chunk's elements and be changed again. What it matches on is the conjunct holding an IN list, or
// the WHERE / ON conjuncts naming the VALUES rows joined in. Names compare case-insensitively.
//
// On PostgreSQL and CockroachDB, also an upsert whose update sets a column of its conflict target (ON CONFLICT (k)
// DO UPDATE SET k = excluded.k + 1), or of a constraint it names: one statement fails when a row it changed
// conflicts with a later row ("cannot affect row a second time"), where a later chunk would change it again.
// MySQL, MariaDB and SQLite apply the rows of one statement one after the other, each seeing the rows before it,
// as the chunks do.
func chunkedUpdateMovesRows(cs *compiledStmt, toks []dtok) string {
	match := matchParens(toks)
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == dtWord && toks[i].text == w
	}
	name := func(t dtok) string { return strings.ToLower(unquoteName(t, cs.dialect)) }
	set, conflict := -1, -1
	for i := 0; i < len(toks); i++ {
		switch {
		case toks[i].kind == dtOpen:
			i = match[i]
		case word(i, "merge"):
			return "it is a MERGE: a later chunk would match the rows the earlier chunks inserted"
		case set < 0 && word(i, "set"):
			set = i
		case conflict < 0 && word(i, "conflict") && word(i-1, "on"):
			conflict = i
		}
	}
	if set < 0 || cs.StmtVerb != genrt.VerbUpdate && cs.StmtVerb != genrt.VerbInsert {
		return ""
	}
	if engineStyle[cs.dialect] == genrt.DialectDollar && hasUnicodeName(toks) {
		return `it sets columns and has a U&"..." identifier, which sqlgen does not decode`
	}
	// The columns the SET list assigns: each item is (a, b, ...) = ... or [qualifier.]column = ..., the column being
	// the first name on PostgreSQL (c.f is the field f of the composite column c) and the last one elsewhere
	// (t.c). An upsert's k = excluded.k keeps k: the conflicting row has the key of the row proposed.
	assigned := map[string]bool{}
	for i := set + 1; i < len(toks); {
		switch {
		case keepsKey(cs, toks, i):
		case toks[i].kind == dtOpen:
			for k := i + 1; k < match[i]; k++ {
				if isNameTok(toks[k]) {
					assigned[name(toks[k])] = true
				}
			}
		default:
			col := i
			for k := i; engineStyle[cs.dialect] != genrt.DialectDollar && k < len(toks) &&
				(isNameTok(toks[k]) || isDotTok(toks[k])); k++ {
				if isNameTok(toks[k]) {
					col = k
				}
			}
			assigned[name(toks[col])] = true
		}
		// to the next item: past a top-level comma, or the end of the list
		for i < len(toks) && toks[i].kind != dtComma {
			t := toks[i]
			if t.kind == dtWord && (t.text == "from" || t.text == "where" || t.text == "returning" || t.text == "order" ||
				t.text == "limit") || t.kind == dtOp && t.text == ";" {
				i = len(toks)
				break
			}
			if t.kind == dtOpen {
				i = match[i]
			}
			i++
		}
		i++
	}
	if cs.StmtVerb == genrt.VerbInsert {
		return upsertMovesKey(cs, toks, match, conflict, assigned)
	}
	// conjunct returns the names of the conjunct holding toks[i], at i's own level: up to an AND, a clause keyword
	// or the enclosing parenthesis on either side, groups included.
	conjunct := func(i int) []string {
		lo, hi := i, i
		for lo > 0 {
			p := toks[lo-1]
			if p.kind == dtOpen || p.kind == dtWord && (p.text == "and" || clauseWords[p.text]) {
				break
			}
			lo--
			if p.kind == dtClose {
				lo = match[lo]
			}
		}
		for hi+1 < len(toks) {
			n := toks[hi+1]
			if n.kind == dtClose || n.kind == dtWord && (n.text == "and" || clauseWords[n.text]) || n.kind == dtOp && n.text == ";" {
				break
			}
			hi++
			if n.kind == dtOpen {
				hi = match[hi]
			}
		}
		var names []string
		for k := lo; k <= hi; k++ {
			if isNameTok(toks[k]) {
				names = append(names, name(toks[k]))
			}
		}
		return names
	}
	ci := slices.IndexFunc(toks, func(t dtok) bool { return t.kind == dtColl })
	var matched []string
	if ci >= 2 && word(ci-2, "in") {
		matched = conjunct(ci - 2)
	} else {
		// A VALUES join: every top-level WHERE / ON conjunct that names its rows (alias.col).
		alias := ""
		if word(0, "with") {
			alias = toks[1].text
		} else {
			for o := ci - 1; o >= 0; o-- {
				if toks[o].kind == dtOpen && match[o] > ci {
					a := match[o] + 1
					if word(a, "as") {
						a++
					}
					if a < len(toks) {
						alias = toks[a].text
					}
					break
				}
			}
		}
		clause := ""
		for i := 0; i < len(toks); i++ {
			switch t := toks[i]; {
			case t.kind == dtOpen:
				i = match[i]
			case t.kind == dtWord && clauseWords[t.text]:
				clause = t.text
			case (clause == "where" || clause == "on") && t.kind == dtWord && t.text == alias && i+1 < len(toks) &&
				isDotTok(toks[i+1]):
				matched = append(matched, conjunct(i)...)
			}
		}
	}
	for _, n := range matched {
		if assigned[n] {
			return "it sets " + n + ", which its collection matches on: a later chunk would match the rows the earlier chunks changed"
		}
	}
	return ""
}

// keepsKey reports whether the SET item at toks[i] of an INSERT's upsert is k = excluded.k, alone.
func keepsKey(cs *compiledStmt, toks []dtok, i int) bool {
	word := func(i int, w string) bool {
		return i < len(toks) && toks[i].kind == dtWord && toks[i].text == w
	}
	if cs.StmtVerb != genrt.VerbInsert || i+4 >= len(toks) || !isNameTok(toks[i]) || toks[i+1].kind != dtOp ||
		toks[i+1].text != "=" || !word(i+2, "excluded") || !isDotTok(toks[i+3]) || !isNameTok(toks[i+4]) ||
		!strings.EqualFold(unquoteName(toks[i], cs.dialect), unquoteName(toks[i+4], cs.dialect)) {
		return false
	}
	n := i + 5
	return n == len(toks) || toks[n].kind == dtComma || word(n, "where") || word(n, "returning") ||
		toks[n].kind == dtOp && toks[n].text == ";"
}

// upsertMovesKey reports why the INSERT in toks, whose top-level ON CONFLICT is at toks[c] (or c < 0) and whose
// update assigns the columns assigned, may not be chunked, or "" (see chunkedUpdateMovesRows).
func upsertMovesKey(cs *compiledStmt, toks []dtok, match []int, c int, assigned map[string]bool) string {
	if c < 0 || engineStyle[cs.dialect] != genrt.DialectDollar {
		return ""
	}
	const fails = "one statement fails when a row it changed conflicts again (cannot affect row a second time), " +
		"where a later chunk would change it again"
	if c+1 == len(toks) || toks[c+1].kind != dtOpen {
		return "its ON CONFLICT names no columns (ON CONSTRAINT), and its update may set the constraint's: " + fails
	}
	for k := c + 2; k < match[c+1]; k++ {
		if n := strings.ToLower(unquoteName(toks[k], cs.dialect)); isNameTok(toks[k]) && assigned[n] {
			return "its ON CONFLICT update sets " + n + ", a column of its conflict target: " + fails
		}
	}
	return ""
}

// decomposableShape reports whether the collection of cs stands where its chunks' results concatenate.
func decomposableShape(cs *compiledStmt, toks []dtok) (bool, string) {
	ci := -1
	for i, t := range toks {
		if t.kind == dtColl {
			ci = i
			break
		}
	}
	if ci < 0 {
		return false, "the collection is not at the top level of the statement"
	}
	// match[i] is the index of the matching paren of an open/close token; stack holds the groups enclosing ci.
	match := make([]int, len(toks))
	var open, stack []int
	for i, t := range toks {
		switch t.kind {
		case dtOpen:
			open = append(open, i)
		case dtClose:
			if len(open) == 0 {
				return false, "unbalanced parentheses"
			}
			o := open[len(open)-1]
			open = open[:len(open)-1]
			match[o], match[i] = i, o
		}
		if i == ci {
			stack = append(stack, open...)
		}
	}
	if len(open) != 0 {
		return false, "unbalanced parentheses"
	}
	// levelToks returns the indexes of the tokens directly inside the group opened at o (o = -1: top level),
	// nested groups represented by their open paren.
	levelToks := func(o int) []int {
		lo, hi := 0, len(toks)
		if o >= 0 {
			lo, hi = o+1, match[o]
		}
		var out []int
		for i := lo; i < hi; i++ {
			out = append(out, i)
			if toks[i].kind == dtOpen {
				i = match[i]
			}
		}
		return out
	}
	checkLevel := func(o int, orToo bool) (bool, string) {
		lvl := levelToks(o)
		for _, i := range lvl {
			t := toks[i]
			if t.kind != dtWord {
				continue
			}
			if nonDecomposableWords[t.text] {
				w := strings.ToUpper(t.text)
				if w == "GROUP" || w == "ORDER" {
					w += " BY"
				}
				return false, "it uses " + w
			}
			if orToo && t.text == "or" {
				return false, "the collection is combined with OR"
			}
		}
		return true, ""
	}

	if cs.batchIsValues() {
		if len(stack) != 0 {
			return false, "the VALUES list is not at the top level"
		}
		return checkLevel(-1, false)
	}
	switch cs.StmtVerb {
	case genrt.VerbSelect, genrt.VerbUpdate, genrt.VerbDelete:
	default:
		return false, "the collection is not an IN list of a SELECT, UPDATE or DELETE"
	}
	if ci > 0 && toks[ci-1].kind == dtWord && toks[ci-1].text == "values" {
		if len(stack) == 1 && cs.StmtVerb != genrt.VerbSelect {
			if ok, why := valuesJoinDecomposable(toks, match, stack[0]); ok {
				return checkLevel(-1, true)
			} else if why != "" {
				return false, why
			}
		}
		return false, "the VALUES list feeds a CTE, sub-query or derived table"
	}
	if len(stack) == 0 {
		return false, "the collection is not an IN list"
	}
	list := stack[len(stack)-1]
	if match[list] != ci+1 || list != ci-1 {
		return false, "the collection is not an IN list"
	}
	groups := stack[:len(stack)-1] // enclosing groups, outermost first
	// item is the token range [from, to] of the element containing the collection at the current level.
	from, to := list, match[list]
	for g := len(groups); g >= 0; g-- {
		o := -1
		if g > 0 {
			o = groups[g-1]
		}
		if ok, why := checkLevel(o, true); !ok {
			return false, why
		}
		lvl := levelToks(o)
		pos := slices.Index(lvl, from)
		if pos < 0 {
			panic(fmt.Sprintf("sqlgen: internal: token %d, which holds the collection, is not at the level of group %d", from, o))
		}
		start := pos
		if g == len(groups) {
			// The IN predicate: `<operand> IN (coll)`; walk back over the left operand.
			if pos == 0 || toks[lvl[pos-1]].text != "in" {
				return false, "the collection is not an IN list"
			}
			start = pos - 1
			for start > 0 {
				t := toks[lvl[start-1]]
				if t.kind == dtWord && t.text == "and" || t.kind == dtWord && clauseWords[t.text] {
					break
				}
				switch {
				case t.kind == dtWord && leftOperandBadWords[t.text]:
					return false, "the IN list is under " + strings.ToUpper(t.text)
				case t.kind == dtOp && t.text != "." && t.text != "::":
					return false, "the IN list is part of a larger expression"
				case t.kind == dtComma:
					return false, "the collection is not in the WHERE clause"
				}
				start--
			}
			if start == pos-1 {
				return false, "the IN list has no left operand"
			}
		} else {
			// A plain boolean group: no sub-query at its level.
			for _, i := range levelToks(groups[g]) {
				if t := toks[i]; t.kind == dtWord && (t.text == "select" || t.text == "values" || t.text == "with") {
					return false, "the collection is inside a sub-query"
				}
			}
		}
		// The element must be a whole conjunct: preceded by AND / WHERE / the group start, followed by AND /
		// the group end / a clause keyword.
		if start > 0 {
			prev := toks[lvl[start-1]]
			switch {
			case prev.kind == dtWord && prev.text == "and":
			case prev.kind == dtWord && prev.text == "where" && o == -1:
			default:
				return false, "the collection is not a conjunct of the WHERE clause"
			}
		} else if o == -1 {
			return false, "the collection is not in the WHERE clause"
		}
		if to+1 < len(toks) && (o == -1 || to+1 < match[o]) {
			next := toks[to+1]
			if !(next.kind == dtWord && (next.text == "and" || next.text == "returning" || next.text == "for" || nonDecomposableWords[next.text])) {
				return false, "the IN list is part of a larger expression"
			}
		}
		if o == -1 {
			// The first clause keyword before the conjunct must be WHERE.
			for k := start - 1; k >= 0; k-- {
				if t := toks[lvl[k]]; t.kind == dtWord && clauseWords[t.text] {
					if t.text != "where" {
						return false, "the collection is not in the WHERE clause"
					}
					break
				}
			}
			break
		}
		from, to = o, match[o]
	}
	return true, ""
}

// chunkedWriteReads reports why the chunks of cs, a decomposable INSERT, UPDATE or DELETE, may not return what
// the whole statement returns, or "". The chunks run one after the other, so whatever a chunk reads besides the
// rows it writes and its own part of the collection may already hold the earlier chunks' writes: a sub-query or
// CTE (UPDATE t SET n = (SELECT max(n) FROM t) + 1 sets a later chunk's rows from the earlier chunks' values), or
// a table joined in by FROM, USING, JOIN or a comma, besides the collection's own VALUES rows. sqlgen knows no
// schema, so every table counts: another name may stand for the written one (a view, a synonym, the search path).
func chunkedWriteReads(cs *compiledStmt, toks []dtok) string {
	const subQuery = "it writes and has a sub-query or CTE, which would read the earlier chunks' writes"
	// Row templates hold SQL too: VALUES :rows:[]R(ID:int64, (SELECT count(*) FROM t)).
	all := toks
	var templates func(blk *parsedBlock)
	templates = func(blk *parsedBlock) {
		for _, sl := range blk.Slots {
			switch {
			case sl.Kind == genrt.SlotTupleSlice:
				all = lexDecompSQL(cs.lx, all, strings.Join(cs.Params[sl.ParamIdx].Tuple.Segments, " ? "))
			case sl.Inner != nil:
				templates(sl.Inner)
			}
		}
	}
	templates(&cs.Root)
	for i, t := range all {
		if t.kind != dtWord {
			continue
		}
		if t.text == "select" {
			return subQuery
		}
		// (TABLE u), and a CTE body that writes: (DELETE FROM u RETURNING id). A word before "(" is a function
		// (MySQL's INSERT(str, pos, len, new)).
		if i > 0 && all[i-1].kind == dtOpen && (i+1 == len(all) || all[i+1].kind != dtOpen) &&
			(t.text == "table" || t.text == "with" || t.text == "insert" || t.text == "update" || t.text == "delete" || t.text == "merge") {
			return subQuery
		}
	}

	match := matchParens(toks)
	ci := slices.IndexFunc(toks, func(t dtok) bool { return t.kind == dtColl })
	holdsColl := func(o int) bool { return toks[o].kind == dtOpen && o < ci && ci < match[o] }
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == dtWord && toks[i].text == w
	}
	// cte is the name of WITH cte[(cols)] AS (VALUES coll): the collection's rows, which a chunk may join.
	cte := ""
	if word(0, "with") && len(toks) > 1 && toks[1].kind == dtWord {
		i := 2
		if i < len(toks) && toks[i].kind == dtOpen {
			i = match[i] + 1
		}
		if word(i, "as") && i+1 < len(toks) && holdsColl(i+1) {
			cte = toks[1].text
		}
	}
	// The top level, a clause at a time. A table list is the target of UPDATE or DELETE FROM (its first table
	// is the written one) or the sources of FROM / USING; each further table of a list, introduced by a comma or a
	// join, and each source, must be the collection's rows.
	const otherTable = "it writes and reads another table (FROM, USING, JOIN or a comma), which may hold the earlier chunks' writes"
	// deleteFrom reports whether the FROM at toks[i] names the written table: DELETE [LOW_PRIORITY] [QUICK]
	// [IGNORE] FROM t (in MySQL's DELETE t1 FROM t1 JOIN ..., FROM lists sources).
	deleteFrom := func(i int) bool {
		k := i - 1
		for word(k, "low_priority") || word(k, "quick") || word(k, "ignore") {
			k--
		}
		return word(k, "delete")
	}
	inList, verbSeen := false, false
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		introduces := false
		switch {
		case t.kind == dtOpen:
			i = match[i]
			continue
		case t.kind == dtComma:
			introduces = inList
		case t.kind != dtWord:
			continue
		case verbSeen && t.text == "update":
			// ON DUPLICATE KEY UPDATE, ON CONFLICT DO UPDATE: assignments follow
			inList = false
		case t.text == "update" || t.text == "delete" || t.text == "insert":
			inList, verbSeen = t.text == "update", true // UPDATE t: the written table
		case t.text == "from" && deleteFrom(i):
			inList = true
		case t.text == "from" || t.text == "using" || t.text == "join" || t.text == "straight_join":
			inList, introduces = true, true
		case t.text == "set" || t.text == "where" || t.text == "returning" || t.text == "values":
			inList = false
		}
		if !introduces {
			continue
		}
		next := i + 1
		if next < len(toks) && (holdsColl(next) || cte != "" && toks[next].kind == dtWord && toks[next].text == cte) {
			continue
		}
		return otherTable
	}
	return ""
}

// outerJoinWords make a join keep rows that match no row of the VALUES source: every chunk would touch
// them again.
var outerJoinWords = setOf("left", "right", "full", "outer", "natural", "lateral")

// valuesJoinDecomposable reports whether the VALUES list in the group opened at o (the statement's only
// group around the collection) is a row source joined into a top-level UPDATE or DELETE, which is
// row-wise: each target row is changed by the source rows it matches, so a chunk of the source changes
// what those rows match. The accepted shapes are
//
//	UPDATE t SET ... FROM (VALUES coll) [AS] v[(cols)] WHERE ... t.c = v.c ...
//	DELETE FROM t USING (VALUES coll) [AS] v[(cols)] WHERE ... t.c = v.c ...
//	UPDATE t JOIN (VALUES coll) [AS] v[(cols)] ON t.c = v.c SET ...
//	WITH v[(cols)] AS (VALUES coll) UPDATE ... FROM v WHERE ... t.c = v.c ...   (and DELETE ... USING v)
//
// with an equality between a column of v and a column of another table as a conjunct of the top-level
// WHERE or ON, only inner joins, the CTE the statement's only one and v referenced as a table only by the
// statement's own FROM / USING / JOIN. The caller checks the top level for aggregates, GROUP BY, DISTINCT,
// ORDER BY, LIMIT, set operations and OR. why is "" when the VALUES list is not in one of these positions.
func valuesJoinDecomposable(toks []dtok, match []int, o int) (bool, string) {
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == dtWord && toks[i].text == w
	}
	isWord := func(i int) bool { return i >= 0 && i < len(toks) && toks[i].kind == dtWord }
	alias, aliasAt, cte := "", -1, false
	switch {
	case word(o-1, "from") || word(o-1, "using") || word(o-1, "join") || o > 0 && toks[o-1].kind == dtComma:
		i := match[o] + 1
		if word(i, "as") {
			i++
		}
		if !isWord(i) || clauseWords[toks[i].text] || nonDecomposableWords[toks[i].text] {
			return false, "the VALUES source has no alias"
		}
		alias, aliasAt = toks[i].text, i
	case word(o-1, "as") && word(0, "with"):
		// WITH v[(cols)] AS (VALUES coll) <UPDATE | DELETE>
		i := 1
		if !isWord(i) || toks[i].text == "recursive" {
			return false, ""
		}
		alias, aliasAt = toks[i].text, i
		i++
		if i < len(toks) && toks[i].kind == dtOpen {
			i = match[i] + 1
		}
		if i != o-1 {
			return false, ""
		}
		if !(word(match[o]+1, "update") || word(match[o]+1, "delete")) {
			return false, "the VALUES source is not the statement's only CTE"
		}
		cte = true
	default:
		return false, ""
	}
	depth := 0
	tableRefs, joinPred := 0, false
	clause := ""
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		switch t.kind {
		case dtOpen:
			depth++
			continue
		case dtClose:
			depth--
			continue
		}
		if t.kind != dtWord {
			continue
		}
		if depth == 0 {
			if outerJoinWords[t.text] {
				return false, "the VALUES source is joined with an outer join"
			}
			switch t.text {
			case "where", "on", "set", "from", "using", "join", "returning", "update", "delete":
				clause = t.text
			}
		}
		if t.text != alias || i == aliasAt {
			continue
		}
		if i+2 < len(toks) && toks[i+1].kind == dtOp && toks[i+1].text == "." && isWord(i+2) {
			// v.col: a join predicate when it is one side of a top-level equality in WHERE / ON whose other
			// side is a column of another table
			if depth == 0 && (clause == "where" || clause == "on") {
				if joinConjunct(toks, i, alias) {
					joinPred = true
				}
			}
			i += 2
			continue
		}
		// v as a table: only the statement's own FROM / USING / JOIN may name the CTE
		if !cte || depth != 0 || !(word(i-1, "from") || word(i-1, "using") || word(i-1, "join") || toks[i-1].kind == dtComma) {
			return false, "the VALUES source is used outside the join"
		}
		tableRefs++
	}
	if cte && tableRefs != 1 {
		return false, "the VALUES source is used outside the join"
	}
	if !joinPred {
		return false, "the VALUES source is not joined by an equality in WHERE / ON"
	}
	return true, ""
}

// colRef returns the token range [from, to] of the column reference (`col` or `tbl.col`) that starts
// (dir +1) or ends (dir -1) at toks[at], or ok false.
func colRef(toks []dtok, at, dir int) (from, to int, ok bool) {
	if at < 0 || at >= len(toks) || toks[at].kind != dtWord {
		return 0, 0, false
	}
	from, to = at, at
	if dir > 0 && at+2 < len(toks) && toks[at+1].kind == dtOp && toks[at+1].text == "." && toks[at+2].kind == dtWord {
		to = at + 2
	} else if dir < 0 && at-2 >= 0 && toks[at-1].kind == dtOp && toks[at-1].text == "." && toks[at-2].kind == dtWord {
		from = at - 2
	}
	return from, to, true
}

// joinConjunct reports whether alias.col at toks[i:i+3] is one side of an equality with a column of another
// table that is a whole conjunct (preceded by WHERE / ON / AND, followed by AND, a clause keyword or the end).
func joinConjunct(toks []dtok, i int, alias string) bool {
	isEq := func(k int) bool { return k >= 0 && k < len(toks) && toks[k].kind == dtOp && toks[k].text == "=" }
	var from, to int
	switch {
	case isEq(i + 3):
		f, t, ok := colRef(toks, i+4, +1)
		if !ok || toks[f].text == alias {
			return false
		}
		from, to = i, t
	case isEq(i - 1):
		f, _, ok := colRef(toks, i-2, -1)
		if !ok || toks[f].text == alias {
			return false
		}
		from, to = f, i+2
	default:
		return false
	}
	if p := from - 1; p < 0 || toks[p].kind != dtWord || !(toks[p].text == "where" || toks[p].text == "on" || toks[p].text == "and") {
		return false
	}
	n := to + 1
	return n >= len(toks) || toks[n].kind == dtWord && (toks[n].text == "and" || clauseWords[toks[n].text])
}

// distinctFromAsOp turns the DISTINCT FROM of `a IS [NOT] DISTINCT FROM b` into one operator token: a row-wise
// comparison, neither the DISTINCT nor the FROM clause of the level that holds it.
func distinctFromAsOp(toks []dtok) []dtok {
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == dtWord && toks[i].text == w
	}
	out := make([]dtok, 0, len(toks))
	for i := 0; i < len(toks); i++ {
		if word(i, "distinct") && word(i+1, "from") && (word(i-1, "is") || word(i-1, "not") && word(i-2, "is")) {
			out = append(out, dtok{kind: dtOp, text: "distinct from", opt: toks[i].opt})
			i++
			continue
		}
		out = append(out, toks[i])
	}
	return out
}
