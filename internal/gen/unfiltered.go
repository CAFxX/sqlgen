package gen

// The guard against unfiltered writes.
//
// An absent option switches its block off, so a statement whose filter sits in blocks widens when a caller
// forgets one. For SELECT that is the point; for a write it can rewrite or empty a table. checkWrites therefore
// generates a statement with optional blocks or composed queries only when, for each write in it that can change
// rows already there (wherever it stands: a data-modifying CTE, after EXPLAIN, after a ';'), it can prove from
// the text a filter that no option takes away. For an UPDATE or DELETE:
//
//   - the WHERE keyword is outside every block, and nothing at the top level of what follows it, inside the
//     blocks there included, is an alternative (OR, XOR, MySQL's ||): the condition is then an AND of operands,
//     whatever the options (generated SQL adds none: a cursor predicate is parenthesised, a query cannot stand
//     at that level);
//   - one of those operands, outside every block (a block beside it starts or ends with AND), is
//     <column> <comparison> <value>, or a parenthesised condition that has such an operand, where the column
//     is one of the table the write changes: qualifier.column,
//     the qualifier being the table's alias, or its name when it has none; a bare column only when the write
//     reads no other table. The comparison is =, <=>, <, <=, >, >=, IN (...), = ANY (...) or BETWEEN ... AND
//     ...; the value names no column (parameters, literals, and arithmetic, casts and function calls of them).
//
// Each table a write changes needs such an operand: a MySQL multi-table UPDATE changes the tables its SET list
// qualifies, a multi-table DELETE those it lists.
//
// An upsert or a REPLACE changes the rows its new ones conflict with. The expressions that give them may call
// only functions known to return one value (a set-returning one multiplies the rows past any proof). Then rows
// it lists need no proof, and rows a query supplies need the query to filter the one table it reads as above, or
// (no REPLACE) each ON CONFLICT target to name a column that the query gives a value. A MERGE is never proven,
// nor a statement that starts with another word than readStatements; text the analysis cannot read is refused,
// since it may hold any of these.
//
// The operand speaks of the changed table's own columns against values no row supplies, so the names that WITH
// queries, derived tables and joins declare need no tracking: whatever else the condition says can only narrow
// what the operand allows. Whatever the rule does not recognise counts as unfiltered. It guards against filters
// that options take away, not against a value chosen to match every row (id > :min with the smallest min).
// allow_unfiltered: true on the statement accepts the risk.
//
// It also rejects an UPDATE (or upsert) whose SET list is not valid SQL for every combination of options.

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/sqlfunc"
)

type condTokKind uint8

const (
	ctWord     condTokKind = iota // keyword or unquoted identifier, lower-cased
	ctQuoted                      // quoted identifier, lower-cased without quotes
	ctDQuoted                     // SQLite or MySQL "...": an identifier or a string, as the context and settings make it
	ctString                      // string literal
	ctNumber                      // numeric literal
	ctOp                          // operator or punctuation
	ctParam                       // a bound parameter
	ctOpaque                      // other generated SQL: a composed query, a cursor predicate, an ORDER BY or column list
	ctOpenBlk                     // start of an optional block (only before the tree is built)
	ctCloseBlk                    // end of an optional block (only before the tree is built)
)

type condTok struct {
	kind condTokKind
	text string
	// ident is the name a word or quoted identifier stands for, as the engine compares names: two names with the
	// same ident are the same name (others may be too: PostgreSQL truncates names, SQLite ignores case).
	ident string
}

// condNode is a token, or (group != 0) a parenthesised '(', bracketed '[', CASE ... END 'c' or optional block
// '{' list of nodes.
type condNode struct {
	condTok
	group byte
	kids  []condNode
}

func (n condNode) is(word string) bool {
	return n.group == 0 && (n.kind == ctWord || n.kind == ctOp) && n.text == word
}

// sqlFamily is the dialect as the analysis sees it; comments, string literals and quoted identifiers are
// read by lx, the generator's one reading of SQL text.
type sqlFamily struct {
	lx                      sqlLexer
	mysql, postgres, sqlite bool
}

func familyOf(dialect string) sqlFamily {
	lx := lexerFor(dialect)
	return sqlFamily{lx: lx, mysql: lx.fam == lexMySQL, postgres: lx.fam == lexPostgres, sqlite: lx.fam == lexSQLite}
}

var sqlOperators = []string{"<=>", "->>", "#>>", "::", ":=", "<>", "!=", "<=", ">=", "||", "&&", "@>", "<@", "->", "#>"}

// lex appends the tokens of a piece of SQL text, without comments: the literals and quoted identifiers that
// sqlLexer finds, and between them words, numbers and operators.
func (f sqlFamily) lex(out []condTok, s string) ([]condTok, error) {
	for i := 0; i < len(s); {
		end, kind, err := f.lx.token(s, i)
		if err != nil {
			return nil, err
		}
		switch kind {
		case tokComment:
			if f.mysql && strings.HasPrefix(s[i:], "/*") {
				if _, runs := mysqlExecutableBody(s[i+2 : end-2]); runs && s[i+2] != '+' { // a hint changes no result
					return nil, errors.New("an executable comment (/*! ... */) cannot be analyzed")
				}
			}
			i = end
			continue
		case tokString:
			t := condTok{kind: ctString, text: s[i:end]}
			if f.mysql && s[i] == '"' { // a name with ANSI_QUOTES
				t = condTok{kind: ctDQuoted, text: strings.ToLower(s[i+1 : end-1]), ident: s[i+1 : end-1]}
			}
			out, i = append(out, t), end
			continue
		case tokQuotedIdent:
			k := ctQuoted
			if f.sqlite && s[i] == '"' { // a string where no column has the name
				k = ctDQuoted
			}
			inner := s[i+1 : end-1]
			out, i = append(out, condTok{kind: k, text: strings.ToLower(inner), ident: inner}), end
			continue
		}
		c := s[i]
		switch {
		case isSpaceByte(c):
			i++
		case c >= '0' && c <= '9' || (c == '.' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9'):
			j := numberEnd(s, i)
			if j < len(s) && isWordByte(s[j]) {
				// MySQL reads 1e1or as 1e1 OR, and 1x as a name; other engines reject both or split them.
				return nil, fmt.Errorf("the number at %s runs into a word: separate them with a space", excerpt(s, i))
			}
			out, i = append(out, condTok{kind: ctNumber, text: strings.ToLower(s[i:j])}), j
		case isWordByte(c):
			j := i + 1
			for j < len(s) && (isWordByte(s[j]) || s[j] >= '0' && s[j] <= '9') {
				j++
			}
			ident := s[i:j]
			if f.postgres { // PostgreSQL folds the ASCII letters of an unquoted name
				ident = asciiLower(ident)
			}
			out, i = append(out, condTok{kind: ctWord, text: strings.ToLower(s[i:j]), ident: ident}), j
		default:
			op := s[i : i+1]
			for _, o := range sqlOperators {
				if strings.HasPrefix(s[i:], o) {
					op = o
					break
				}
			}
			out, i = append(out, condTok{kind: ctOp, text: op}), i+len(op)
		}
	}
	return out, nil
}

// isWordByte reports whether b continues a word other than as a digit.
func isWordByte(b byte) bool { return isIdentStartByte(b) || b == '$' || b >= 0x80 }

// numberEnd is the end of the numeric literal at s[i]: decimal digits with an optional fraction and exponent,
// or 0x, 0b, 0o and their digits.
func numberEnd(s string, i int) int {
	digits := func(j int, ok func(byte) bool) int {
		for j < len(s) && ok(s[j]) {
			j++
		}
		return j
	}
	dec := func(b byte) bool { return b >= '0' && b <= '9' }
	if s[i] == '0' && i+2 < len(s) {
		var ok func(byte) bool
		switch s[i+1] | 0x20 {
		case 'x':
			ok = func(b byte) bool { return dec(b) || (b|0x20) >= 'a' && (b|0x20) <= 'f' }
		case 'b':
			ok = func(b byte) bool { return b == '0' || b == '1' }
		case 'o':
			ok = func(b byte) bool { return b >= '0' && b <= '7' }
		}
		if ok != nil && ok(s[i+2]) {
			return digits(i+2, ok)
		}
	}
	j := digits(i, dec)
	if j < len(s) && s[j] == '.' {
		j = digits(j+1, dec)
	}
	if j+1 < len(s) && s[j]|0x20 == 'e' {
		k := j + 1
		if s[k] == '+' || s[k] == '-' {
			k++
		}
		if k < len(s) && dec(s[k]) {
			j = digits(k, dec)
		}
	}
	return j
}

func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

// lexBlock appends the tokens of a parsed block: its text, one token per bound or generated fragment, and
// its optional blocks between markers.
func (f sqlFamily) lexBlock(out []condTok, blk *parsedBlock) ([]condTok, error) {
	var err error
	for i, seg := range blk.Segments {
		if out, err = f.lex(out, seg); err != nil {
			return nil, err
		}
		if i >= len(blk.Slots) {
			continue
		}
		switch sl := blk.Slots[i]; sl.Kind {
		case genrt.SlotScalar, genrt.SlotSlice, genrt.SlotTupleSlice:
			out = append(out, condTok{kind: ctParam, text: "?" + strconv.Itoa(sl.ParamIdx)})
		case genrt.SlotQuery, genrt.SlotSeek, genrt.SlotOrder, genrt.SlotSelectCols:
			out = append(out, condTok{kind: ctOpaque, text: "?generated"})
		// The VALUES list of an INSERT, which the generated code may send as a one-row SELECT: rows the text lists.
		case genrt.SlotInsertValuesOpen:
			out = append(out, condTok{kind: ctWord, text: "values", ident: "values"}, condTok{kind: ctOp, text: "("})
		case genrt.SlotInsertValuesClose:
			out = append(out, condTok{kind: ctOp, text: ")"})
		case genrt.SlotInsertTupleValuesOpen:
			out = append(out, condTok{kind: ctWord, text: "values", ident: "values"})
		case genrt.SlotOptBlock:
			if out, err = f.lexBlock(append(out, condTok{kind: ctOpenBlk}), sl.Inner); err != nil {
				return nil, err
			}
			out = append(out, condTok{kind: ctCloseBlk})
		}
	}
	return out, nil
}

// checkBlockJoins rejects pieces of text that a present or absent optional block puts side by side and that
// then read as other tokens than each reads alone: "-" before an absent block followed by "- 0" is a
// comment, "1" before a block holding "0" is 10. (checkRenderedPlaceholders, which renders the statement,
// looks after the parameters.) before holds the pieces that can precede blk; the result, those that can
// precede what follows it.
func (f sqlFamily) checkBlockJoins(blk *parsedBlock, before []string) ([]string, error) {
	add := func(piece string) error {
		for _, prev := range before {
			apart, err := f.lex(nil, prev)
			if err == nil {
				apart, err = f.lex(apart, piece)
			}
			if err != nil {
				return err
			}
			if joined, err := f.lex(nil, prev+piece); err != nil || !slices.Equal(joined, apart) {
				return fmt.Errorf("%s and %s are read as one when an optional block between or around them is left out or put in: separate the block from the text around it with a space", excerpt(prev[max(len(prev)-12, 0):], 0), excerpt(piece, 0))
			}
		}
		return nil
	}
	for i, seg := range blk.Segments {
		if seg != "" {
			if err := add(seg); err != nil {
				return nil, err
			}
			before = []string{seg}
		}
		if i >= len(blk.Slots) {
			continue
		}
		switch sl := blk.Slots[i]; sl.Kind {
		case genrt.SlotOptBlock:
			inside, err := f.checkBlockJoins(sl.Inner, before)
			if err != nil {
				return nil, err
			}
			before = slices.Compact(append(slices.Clip(before), inside...))
		case genrt.SlotScalar, genrt.SlotSlice, genrt.SlotTupleSlice, genrt.SlotQuery, genrt.SlotSeek, genrt.SlotOrder, genrt.SlotSelectCols:
			if err := add("?"); err != nil {
				return nil, err
			}
			before = []string{"?"}
		}
	}
	return before, nil
}

// condTree groups tokens by parentheses, brackets, CASE ... END and optional blocks. A block that opens or
// closes a group it does not close or open cannot be analyzed.
func condTree(toks []condTok) ([]condNode, error) {
	stack := []condNode{{group: 'r'}}
	open := func(g byte) { stack = append(stack, condNode{group: g}) }
	add := func(n condNode) { top := &stack[len(stack)-1]; top.kids = append(top.kids, n) }
	closeGroup := func(g byte) error {
		top := stack[len(stack)-1]
		if top.group != g {
			return errors.New("an optional block must hold balanced parentheses, brackets and CASE ... END")
		}
		stack = stack[:len(stack)-1]
		add(top)
		return nil
	}
	for _, t := range toks {
		var err error
		switch {
		case t.kind == ctOpenBlk:
			open('{')
		case t.kind == ctCloseBlk:
			err = closeGroup('{')
		case t.kind == ctOp && (t.text == "(" || t.text == "["):
			open(t.text[0])
		case t.kind == ctOp && t.text == ")":
			err = closeGroup('(')
		case t.kind == ctOp && t.text == "]":
			err = closeGroup('[')
		case t.kind == ctWord && t.text == "case":
			open('c')
		case t.kind == ctWord && t.text == "end" && stack[len(stack)-1].group == 'c':
			err = closeGroup('c')
		default:
			add(condNode{condTok: t})
		}
		if err != nil {
			return nil, err
		}
	}
	if len(stack) != 1 {
		return nil, errors.New("an optional block must hold balanced parentheses, brackets and CASE ... END")
	}
	return stack[0].kids, nil
}

func isBlockNode(n condNode) bool { return n.group == '{' }

func isSubquery(n condNode) bool {
	if n.group != '(' || len(n.kids) == 0 {
		return false
	}
	first := n.kids[0]
	return first.is("select") || first.is("with") || first.is("values") || isSubquery(first)
}

// flat is nodes with its optional blocks replaced by what they hold: the nodes at the level of nodes in some
// combination of the options.
func flat(nodes []condNode) []condNode {
	var out []condNode
	for _, n := range nodes {
		if n.group == '{' {
			out = append(out, flat(n.kids)...)
		} else {
			out = append(out, n)
		}
	}
	return out
}

// isName reports whether n is a name the engine reads as one wherever it stands: a word or a quoted identifier.
func isName(n condNode) bool { return n.group == 0 && (n.kind == ctWord || n.kind == ctQuoted) }

// sqlKeywords are the words that are not a column when they stand alone: some are values (CURRENT_DATE, USER,
// TRUE), the others cannot start an expression. A column that has one of these names counts when qualified
// (t.user).
var sqlKeywords = setOf(strings.Fields(`all and any array as asymmetric at between binary both by case cast
	collate cross current_catalog current_date current_role current_schema current_time current_timestamp
	current_user default distinct div else end escape exists false for from full glob group having ilike in inner
	interval is isnull join lateral leading left like limit localtime localtimestamp match mod natural not
	notnull null of offset on only or order outer overlaps placing regexp returning right rlike row rownum
	select session_user similar some symmetric sysdate system_user then trailing true union unique unknown user
	using utc_date utc_time utc_timestamp values when where with xor zone`)...)

// valueWords are the words that are a value standing alone, in every dialect.
var valueWords = setOf("true", "false", "null", "current_date", "current_time", "current_timestamp", "localtime",
	"localtimestamp")

// sqlTypeWords continue a type name (double precision, timestamp with time zone).
var sqlTypeWords = setOf("precision", "varying", "with", "without", "time", "zone", "unsigned", "signed")

// clauseEnd is the index of the first node of nodes that is one of the words, or len(nodes).
func clauseEnd(nodes []condNode, words ...string) int {
	for i, n := range nodes {
		if slices.ContainsFunc(words, n.is) && !(n.is("from") && i > 0 && nodes[i-1].is("distinct")) {
			return i
		}
	}
	return len(nodes)
}

func isAssign(n condNode) bool { return n.is("=") || n.is(":=") }

// setListEnd is the length of the SET list that starts nodes: one of the words ends it, also when a block
// starts with it ({?ByID: WHERE ...}).
func setListEnd(nodes []condNode, words ...string) int {
	heads := slices.Clone(nodes)
	for i, n := range heads {
		if n.group == '{' && len(n.kids) > 0 {
			heads[i] = n.kids[0]
		}
	}
	return clauseEnd(heads, words...)
}

// splitList splits a list at its commas.
func splitList(nodes []condNode) (out [][]condNode) {
	start := 0
	for i, n := range nodes {
		if n.is(",") {
			out, start = append(out, nodes[start:i]), i+1
		}
	}
	return append(out, nodes[start:])
}

// completeAssignment reports whether the text of a SET item outside its blocks is an assignment with both
// sides: SET n = {?Value: :n:int64} and SET n = n + {?By: :d:int64} are not.
func completeAssignment(item []condNode) bool {
	text := slices.DeleteFunc(slices.Clone(item), isBlockNode)
	at := slices.IndexFunc(text, isAssign)
	if at <= 0 || at == len(text)-1 {
		return false
	}
	return !isOperator(text[len(text)-1])
}

// isOperator reports whether n is an operator, which cannot end an expression.
func isOperator(n condNode) bool {
	return n.group == 0 && (n.kind == ctOp || n.is("and") || n.is("or") || n.is("not"))
}

var sqlComparisons = setOf("=", "<>", "!=", "<", ">", "<=", ">=", "<=>", "is", "like", "ilike", "in", "between",
	"regexp", "rlike", "glob", "match", "similar")

func isComparison(n condNode) bool {
	return n.group == 0 && (n.kind == ctOp || n.kind == ctWord) && sqlComparisons[n.text]
}

type writeAnalyzer struct {
	f       sqlFamily
	dialect string
	dynamic bool // the statement has optional blocks
	// why is the reason the first write that can lose its filter can; setErr the first invalid SET list.
	why    string
	setErr string
	// prev holds the three previous unquoted words or operators in text order, blocks transparent ("" for any
	// other token: a quoted "for" is no keyword).
	prev [3]string
}

func (a *writeAnalyzer) saw(token string) { a.prev = [3]string{token, a.prev[0], a.prev[1]} }

// checkSet checks the SET list that starts rest, which one of the words ends, and that no block after a clause
// that a block starts adds to the list.
func (a *writeAnalyzer) checkSet(rest []condNode, words ...string) {
	end := setListEnd(rest, words...)
	a.checkSetList(rest[:end])
	if end < len(rest) && rest[end].group == '{' {
		for _, n := range rest[end+1:] {
			if n.group == '{' && len(n.kids) > 0 && n.kids[0].is(",") && slices.ContainsFunc(n.kids, isAssign) && a.setErr == "" {
				a.setErr = "the SET list is not valid SQL with every combination of options: an optional assignment follows an optional clause that ends the list: put the assignments first"
			}
		}
	}
}

// checkSetList checks that the SET list nodes is a valid list with every combination of its blocks: between
// two commas of the mandatory text there is a mandatory assignment, and an optional assignment brings its own
// comma.
func (a *writeAnalyzer) checkSetList(nodes []condNode) {
	const advice = "; keep at least one assignment outside the optional blocks, and write each optional one with its comma ({?SetName: , name = :name:string} after it, or {?SetName: name = :name:string,} before it)"
	fail := func(why string) {
		if a.setErr == "" {
			a.setErr = "the SET list is not valid SQL with every combination of options: " + why + advice
		}
	}
	comma := func(n condNode) bool { return n.is(",") }
	start := 0
	for end := 0; end <= len(nodes); end++ {
		if end < len(nodes) && !comma(nodes[end]) {
			continue
		}
		item := nodes[start:end]
		start = end + 1
		first, last := -1, -1
		for i, n := range item {
			if n.group != '{' {
				if first < 0 {
					first = i
				}
				last = i
			}
		}
		if !completeAssignment(item) {
			fail("an assignment, or a side of one, can be missing where the list requires it")
			return
		}
		for i, n := range item {
			if n.group != '{' || len(n.kids) == 0 {
				continue
			}
			head, tail := n.kids[0], n.kids[len(n.kids)-1]
			// What a block puts between its own commas is whole assignments; only a block without a comma
			// at either end may start by continuing the expression before it.
			for j, part := range splitList(n.kids) {
				if len(part) > 0 && (j > 0 || comma(head) || comma(tail)) && !completeAssignment(part) {
					fail("an optional assignment is incomplete")
				}
			}
			switch {
			case i < first:
				if comma(head) || !comma(tail) {
					fail("a block before an assignment must end with the comma that separates them")
				}
			case i > last:
				if comma(tail) {
					fail("a block after an assignment must start, not end, with its comma")
				}
				if text := slices.DeleteFunc(slices.Clone(n.kids), isBlockNode); len(text) > 0 && isOperator(text[len(text)-1]) {
					fail("an optional piece ends with an operator")
				}
				// Without a comma the block may only continue the expression before it (n = 1 {?A: + :d}); a
				// comparison cannot be chained with another one.
				if continues := (head.kind == ctOp && !isComparison(head)) || head.is("and") || head.is("or"); !continues && slices.ContainsFunc(n.kids, isAssign) {
					fail("an optional assignment needs the comma that separates it from the one before")
				}
			case slices.ContainsFunc(n.kids, comma):
				fail("a block inside an assignment cannot add assignments")
			}
		}
	}
}

func (a *writeAnalyzer) unfiltered(verb, why string) {
	if a.why == "" {
		a.why = "the " + strings.ToUpper(verb) + " " + why
	}
}

// write analyzes the UPDATE or DELETE whose keyword precedes span.
func (a *writeAnalyzer) write(verb string, span []condNode) {
	setAt := -1
	if verb == "update" {
		setAt = clauseEnd(span, "set")
		if setAt == len(span) {
			if a.dynamic && slices.ContainsFunc(span, isBlockNode) {
				a.setErr = "the SET keyword of the UPDATE must be outside the optional blocks"
			}
			return
		}
		if a.dynamic {
			a.checkSet(span[setAt+1:], "where", "from", "returning", "order", "limit")
		}
	}
	whereAt := setAt + 1 + clauseEnd(span[setAt+1:], "where")
	if whereAt == len(span) {
		a.unfiltered(verb, "has no WHERE clause outside the optional blocks")
		return
	}
	var quals []string
	var joined bool
	if verb == "update" {
		quals, joined = updated(span[:setAt], span[setAt+1:whereAt])
	} else {
		quals, joined = deleted(span[:whereAt])
	}
	if len(quals) == 0 {
		a.unfiltered(verb, "changes a table that cannot be told: write UPDATE t [AS a] SET or DELETE FROM t [AS a] WHERE, and qualify each assignment of a multi-table UPDATE (SET t.n = ...)")
		return
	}
	cond := span[whereAt+1:]
	for _, q := range quals {
		if !a.filters(cond, q, !joined) {
			col := q + ".<column>"
			if !joined {
				col = "<column>"
			}
			a.unfiltered(verb, "has no condition, outside the optional blocks and joined to the rest of its WHERE by AND (no OR), that compares "+col+" with parameters or literals (=, <, >, <=, >=, IN (...), = ANY (...), BETWEEN)")
			return
		}
	}
}

// stripWords drops the words that lead nodes.
func stripWords(nodes []condNode, words ...string) []condNode {
	for len(nodes) > 0 && slices.ContainsFunc(words, nodes[0].is) {
		nodes = nodes[1:]
	}
	return nodes
}

// target reads the table reference that starts nodes, name[.name...] [*] [[AS] alias], and returns the name
// that qualifies its columns (the alias, else the table's name) and its length; n == 0 when there is none.
func target(nodes []condNode) (qual string, n int) {
	name := func(i int) bool {
		return i < len(nodes) && nodes[i].ident != "" && (isName(nodes[i]) || nodes[i].kind == ctDQuoted && nodes[i].group == 0)
	}
	if !name(0) {
		return "", 0
	}
	qual, n = nodes[0].ident, 1
	for name(n+1) && nodes[n].is(".") {
		qual, n = nodes[n+1].ident, n+2
	}
	if n < len(nodes) && nodes[n].is("*") { // PostgreSQL's ONLY t *
		n++
	}
	as := n < len(nodes) && nodes[n].is("as")
	switch {
	case as && name(n+1):
		return nodes[n+1].ident, n + 2
	case as:
		return "", 0
	case name(n) && !nodes[n].is("using"):
		return nodes[n].ident, n + 1
	}
	return qual, n
}

// tableList reads the list of table names that starts nodes (a multi-table DELETE's: t1, t2.*) and returns
// them and the list's length.
func tableList(nodes []condNode) (quals []string, n int) {
	for n < len(nodes) && isName(nodes[n]) {
		quals, n = append(quals, nodes[n].ident), n+1
		if n+1 < len(nodes) && nodes[n].is(".") && nodes[n+1].is("*") {
			n += 2
		}
		if n+1 >= len(nodes) || !nodes[n].is(",") {
			break
		}
		n++
	}
	return quals, n
}

// updated returns the qualifiers of the tables an UPDATE changes, from head (between UPDATE and SET) and rest
// (from SET to WHERE), and whether it reads other tables.
func updated(head, rest []condNode) (quals []string, joined bool) {
	head = stripWords(head, "low_priority", "ignore", "only")
	if len(head) > 1 && head[0].is("or") { // SQLite's UPDATE OR IGNORE
		head = head[2:]
	}
	if q, n := target(head); n > 0 && n == len(head) {
		rest = flat(rest)
		return []string{q}, clauseEnd(rest, "from") < len(rest) // UPDATE ... SET ... FROM
	}
	// MySQL's multi-table UPDATE changes the tables its SET list qualifies.
	set := flat(rest[:setListEnd(rest, "where")])
	for _, item := range splitList(set) {
		if len(item) < 4 || !isName(item[0]) || !item[1].is(".") || !isName(item[2]) || !isAssign(item[3]) {
			return nil, true
		}
		if !slices.Contains(quals, item[0].ident) {
			quals = append(quals, item[0].ident)
		}
	}
	return quals, true
}

// deleted returns the qualifiers of the tables a DELETE changes, from head (between DELETE and WHERE), and
// whether it reads other tables.
func deleted(head []condNode) (quals []string, joined bool) {
	head = stripWords(head, "low_priority", "quick", "ignore")
	if len(head) == 0 || !head[0].is("from") { // MySQL's DELETE t1, t2 FROM ...
		quals, n := tableList(head)
		if n == 0 || n == len(head) || !head[n].is("from") {
			return nil, true
		}
		return quals, true
	}
	head = stripWords(head[1:], "only")
	q, n := target(head)
	switch {
	case n > 0 && n == len(head):
		return []string{q}, false
	case n > 0 && head[n].is("using"): // PostgreSQL's DELETE FROM t USING u, MySQL's DELETE FROM t USING t JOIN u
		return []string{q}, true
	}
	if quals, n := tableList(head); n > 0 && n < len(head) && head[n].is("using") { // MySQL's DELETE FROM t1, t2 USING
		return quals, true
	}
	return nil, true
}

// filters reports whether the condition cond, which follows WHERE, has an AND operand that compares a column of
// qual (bare: or an unqualified column) with a value however the options fall.
func (a *writeAnalyzer) filters(cond []condNode, qual string, bare bool) bool {
	// The whole rest of the write, not just up to RETURNING, ORDER or LIMIT: those words may be columns.
	if slices.ContainsFunc(flat(cond), func(n condNode) bool {
		return n.is("or") || n.is("xor") || (a.f.mysql && n.is("||"))
	}) {
		return false
	}
	cond = cond[:clauseEnd(cond, "returning", "order", "limit")]
	// Split at the ANDs that are not BETWEEN's; a block cannot hold or follow a BETWEEN, so that the split is
	// the same with every combination of options.
	var operands [][]condNode
	start, between := 0, 0
	for i, n := range cond {
		switch {
		case n.group == '{':
			if between > 0 || slices.ContainsFunc(flat(n.kids), func(k condNode) bool { return k.is("between") }) {
				return false
			}
		case n.is("between"):
			between++
		case n.is("and") && between > 0:
			between--
		case n.is("and"):
			operands, start = append(operands, cond[start:i]), i+1
		}
	}
	operands = append(operands, cond[start:])
	for _, op := range operands {
		// A block before the operand ends with AND, one after it starts with AND or a clause that ends the
		// condition: present or not, the operand stays one.
		for len(op) > 0 && op[0].group == '{' && len(op[0].kids) > 0 && op[0].kids[len(op[0].kids)-1].is("and") {
			op = op[1:]
		}
		for len(op) > 0 && op[len(op)-1].group == '{' && len(op[len(op)-1].kids) > 0 &&
			slices.ContainsFunc([]string{"and", "returning", "order", "limit"}, op[len(op)-1].kids[0].is) {
			op = op[:len(op)-1]
		}
		if slices.ContainsFunc(op, isBlockNode) {
			continue
		}
		if len(op) == 1 && op[0].group == '(' && !isSubquery(op[0]) && a.filters(op[0].kids, qual, bare) {
			return true
		}
		if a.isFilter(op, qual, bare) {
			return true
		}
	}
	return false
}

// isFilter reports whether the operand nodes is <column> <comparison> <value>, the column one of qual (bare: or
// an unqualified one).
func (a *writeAnalyzer) isFilter(nodes []condNode, qual string, bare bool) bool {
	var rest []condNode
	switch {
	case len(nodes) > 3 && isName(nodes[0]) && nodes[0].ident == qual && nodes[1].is(".") && isName(nodes[2]):
		rest = nodes[3:]
	case len(nodes) > 1 && bare && isName(nodes[0]) && !(nodes[0].kind == ctWord && sqlKeywords[nodes[0].text]):
		rest = nodes[1:]
	default:
		return false
	}
	op, rest := rest[0], rest[1:]
	switch {
	case len(rest) == 0:
		return false
	case op.is("in"):
		return len(rest) == 1 && rest[0].group == '(' && !isSubquery(rest[0]) &&
			!slices.ContainsFunc(splitList(rest[0].kids), func(v []condNode) bool { return !a.value(v) })
	case op.is("=") && (rest[0].is("any") || rest[0].is("some")):
		return len(rest) == 2 && rest[1].group == '(' && a.value(rest[1].kids)
	case op.is("between"):
		if rest[0].is("symmetric") {
			rest = rest[1:]
		}
		and := slices.IndexFunc(rest, func(n condNode) bool { return n.is("and") })
		return and >= 0 && a.value(rest[:and]) && a.value(rest[and+1:])
	case op.group == 0 && op.kind == ctOp && slices.Contains([]string{"=", "<", "<=", ">", ">=", "<=>"}, op.text):
		return a.value(rest)
	}
	return false
}

// value reports whether nodes is an expression that names no column: parameters, literals, and arithmetic,
// casts and function calls of them.
func (a *writeAnalyzer) value(nodes []condNode) bool {
	operand := true // an operand comes next, else an operator
	for i := 0; i < len(nodes); i++ {
		n := nodes[i]
		if !operand {
			switch {
			case n.is("::") && a.f.postgres:
				end := typeEnd(nodes, i+1)
				if end == i+1 {
					return false
				}
				i = end - 1
			case n.group == 0 && n.kind == ctOp && slices.Contains([]string{"+", "-", "*", "/", "%"}, n.text),
				n.is("||") && !a.f.mysql:
				operand = true
			default:
				return false
			}
			continue
		}
		call := i+1 < len(nodes) && nodes[i+1].group == '(' && n.group == 0 && n.kind == ctWord
		switch {
		case n.is("-") || n.is("+"):
			continue
		case n.group == 0 && (n.kind == ctParam || n.kind == ctString || n.kind == ctNumber),
			n.group == 0 && n.kind == ctWord && valueWords[n.text] && !call:
		case n.group == '(' && !isSubquery(n):
			if !a.value(n.kids) {
				return false
			}
		case call && n.is("cast"):
			kids := nodes[i+1].kids
			as := slices.IndexFunc(kids, func(k condNode) bool { return k.is("as") })
			if as < 0 || !a.value(kids[:as]) || as+1 == len(kids) || typeEnd(kids, as+1) != len(kids) {
				return false
			}
			i++
		case call && !sqlKeywords[n.text]:
			if args := nodes[i+1].kids; len(args) > 0 &&
				slices.ContainsFunc(splitList(args), func(v []condNode) bool { return !a.value(v) }) {
				return false
			}
			i++
		default:
			return false
		}
		operand = false
	}
	return !operand
}

// typeEnd is the end of the type name that starts nodes[i:] (i itself when there is none): a name, qualified or
// of several words, with an optional list of numbers and array brackets.
func typeEnd(nodes []condNode, i int) int {
	if i >= len(nodes) || !isName(nodes[i]) {
		return i
	}
	for i++; i+1 < len(nodes) && nodes[i].is(".") && isName(nodes[i+1]); i += 2 {
	}
	for i < len(nodes) {
		n := nodes[i]
		switch {
		case n.group == 0 && sqlTypeWords[n.text],
			n.group == '[' && len(n.kids) == 0,
			n.group == '(' && !slices.ContainsFunc(n.kids, func(k condNode) bool { return k.kind != ctNumber && !k.is(",") }):
			i++
		default:
			return i
		}
	}
	return i
}

// statementEnd is the length of the statement that starts nodes: up to the first ';', or the first block that
// holds one (a block that ends a statement may as well end it early: the span only shrinks).
func statementEnd(nodes []condNode) int {
	for i, n := range nodes {
		if n.is(";") || n.group == '{' && slices.ContainsFunc(flat(n.kids), func(k condNode) bool { return k.is(";") }) {
			return i
		}
	}
	return len(nodes)
}

// firstNode is the first node of nodes, blocks transparent; the zero node when there is none.
func firstNode(nodes []condNode) condNode {
	for _, n := range nodes {
		if n.group != '{' {
			return n
		}
		if k := firstNode(n.kids); k.text != "" || k.group != 0 {
			return k
		}
	}
	return condNode{}
}

// writeWords are the words that start the writes walk analyzes.
var writeWords = setOf("update", "delete", "insert", "replace", "merge")

// readStatements are the words a statement may start with for the analysis to see every write in it (after
// opening parentheses, and after EXPLAIN and its options); any other statement (TRUNCATE, CALL, DDL, EXPLAIN
// EXECUTE, ...) can change rows in ways it does not read.
var readStatements = setOf("select", "values", "table", "with", "insert", "replace", "update", "delete", "merge")

// unreadStatement returns the first token of the first statement of toks (statements are separated by ';')
// that does not start with one of readStatements, or "" when there is none.
func unreadStatement(toks []condTok) string {
	const start, explain, inside = 0, 1, 2
	state := start
	for _, t := range toks {
		word := t.kind == ctWord && readStatements[t.text]
		switch {
		case t.kind == ctOpenBlk || t.kind == ctCloseBlk:
		case t.kind == ctOp && t.text == ";":
			state = start
		case state == inside:
		case word:
			state = inside
		case state == start && t.kind == ctWord && t.text == "explain":
			state = explain
		case state == start && t.kind == ctOp && t.text == "(":
		case state == explain && !(t.kind == ctWord && slices.Contains([]string{"execute", "create", "declare"}, t.text)):
			// an option of EXPLAIN
		default:
			return t.text
		}
	}
	return ""
}

// walk finds the writes of a node list: every UPDATE, DELETE, INSERT, REPLACE and MERGE that can change rows
// already there, each analyzed over the text up to the end of its statement.
func (a *writeAnalyzer) walk(nodes []condNode) {
	for i, n := range nodes {
		if n.group != 0 {
			if n.group != '{' {
				a.saw("(")
			}
			a.walk(n.kids)
			if n.group != '{' {
				a.saw(")")
			}
			continue
		}
		span := nodes[i+1:]
		if n.kind == ctWord && writeWords[n.text] {
			span = span[:statementEnd(span)]
		}
		// A word that a parenthesised list follows is a function: MySQL's INSERT(...) and REPLACE(...).
		next := firstNode(span)
		switch {
		case n.is("update") || n.is("delete"):
			// Only these keyword sequences make the word part of another clause. After SET or USING a word is a
			// name that ends a SEARCH or CYCLE clause (SEARCH ... SET key UPDATE t ...), and a write follows.
			p, q, r := a.prev[0], a.prev[1], a.prev[2]
			named := q == "set" || q == "using"
			update := n.is("update")
			switch {
			case update && (p == "do" && !named || p == "key" && q == "duplicate" && r == "on"):
				// An upsert: insert looks after its rows.
				if a.dynamic {
					list := span
					if p == "do" {
						list = list[min(len(list), clauseEnd(list, "set")+1):]
					}
					a.checkSet(list, "where", "returning")
				}
			case update && (p == "for" && !named || p == "key" && q == "no" && r == "for"): // a lock clause
			case p == "then" && !named || p == ".": // a MERGE action, a column
			default:
				a.write(n.text, span)
			}
		case (n.is("insert") || n.is("replace") && a.prev[0] != "or") && next.group != '(':
			a.insert(n.text, span)
		case n.is("merge") && next.is("into"):
			a.unfiltered("merge", "cannot be analyzed")
		}
		word := ""
		if n.kind == ctWord || n.kind == ctOp {
			word = n.text
		}
		a.saw(word)
	}
}

// insert analyzes the INSERT or REPLACE whose keyword precedes span. One that can change rows already there
// (REPLACE, SQLite's INSERT OR REPLACE, an ON CONFLICT DO UPDATE or ON DUPLICATE KEY UPDATE upsert) changes
// those its new rows conflict with. Rows written out with VALUES (or MySQL's SET) are as many as the text lists;
// rows a query supplies need a proof that they are filtered: queryFiltered's, or conflictKeyFixed's. Either way
// no expression of a new row may multiply it.
func (a *writeAnalyzer) insert(verb string, span []condNode) {
	head := stripWords(span, "low_priority", "delayed", "high_priority", "ignore")
	replaces := verb == "replace"
	if len(head) > 1 && head[0].is("or") { // SQLite's INSERT OR REPLACE, OR IGNORE, ...
		replaces = replaces || head[1].is("replace")
		head = head[2:]
	}
	if !replaces && !upserts(span) {
		return
	}
	// INTO name[.name...] [AS alias] [(columns)] [OVERRIDING ... VALUE]
	head = stripWords(head, "into")
	i := 0
	for i < len(head) && (isName(head[i]) || head[i].kind == ctDQuoted && head[i].group == 0) &&
		!head[i].is("select") && !head[i].is("values") && !head[i].is("with") {
		i++
		if i+1 < len(head) && head[i].is(".") {
			i++
		} else {
			break
		}
	}
	if i+1 < len(head) && head[i].is("as") {
		i += 2
	}
	var cols []condNode
	if i < len(head) && head[i].group == '(' && !isSubquery(head[i]) {
		cols, i = head[i].kids, i+1
	}
	if i < len(head) && head[i].is("overriding") {
		i += 3
	}
	src := head[min(i, len(head)):]
	if len(src) > 0 && (src[0].is("values") || src[0].is("value") || src[0].is("default") || src[0].is("set")) &&
		!hasSetOperation(src) { // not VALUES (...) UNION SELECT ...
		// PostgreSQL runs a set-returning function in a VALUES list of one row.
		a.checkNewRows(verb, src[1:], "as", "returning")
		return
	}
	body := selectBody(src)
	if body != nil {
		a.checkNewRows(verb, body, "from", "where", "group", "having", "window", "order", "limit", "returning")
	}
	if body == nil || !a.queryFiltered(body) && (replaces || !a.conflictKeyFixed(cols, body, span)) {
		a.unfiltered(verb, "can change rows already there (REPLACE or an upsert), and takes its rows from a query that neither reads a single table under a condition, outside the optional blocks and joined to the rest of its WHERE by AND (no OR), that compares one of its columns with parameters or literals (=, <, >, <=, >=, IN (...), = ANY (...), BETWEEN), nor gives such a value to a column of each ON CONFLICT (...) target; list the rows with VALUES, or filter the query so")
	}
}

// checkNewRows refuses new rows, whose expressions start nodes and end at ON CONFLICT, ON DUPLICATE KEY or one
// of the words, that call a function not known to return one value.
func (a *writeAnalyzer) checkNewRows(verb string, nodes []condNode, words ...string) {
	nodes = flat(nodes)
	end := 0
	for ; end < len(nodes); end++ {
		// A word after AS or '.' is a label or a column (SELECT 1 AS from, t.on), IS DISTINCT FROM an operator.
		n, prev := nodes[end], condNode{}
		if end > 0 {
			prev = nodes[end-1]
		}
		if prev.is("as") || prev.is(".") || prev.is("distinct") && n.is("from") {
			continue
		}
		if slices.ContainsFunc(words, n.is) ||
			n.is("on") && end+1 < len(nodes) && (nodes[end+1].is("conflict") || nodes[end+1].is("duplicate")) {
			break
		}
	}
	if f := a.unknownCall(nodes[:end]); f != "" {
		a.unfiltered(verb, "can change rows already there (REPLACE or an upsert), and its new rows call "+f+
			", which is not known to return one value (a set-returning function multiplies them past any filter; "+
			"a quoted, qualified or unlisted name is not known)")
	}
}

// unknownCall returns the first function that nodes call, in groups and blocks too, other than an unquoted,
// unqualified one that sqlfunc knows as scalar and not set-returning; "" when there is none.
func (a *writeAnalyzer) unknownCall(nodes []condNode) string {
	nodes = flat(nodes)
	for i, n := range nodes {
		if n.group != 0 {
			if f := a.unknownCall(n.kids); f != "" {
				return f
			}
			continue
		}
		called := i+1 < len(nodes) && nodes[i+1].group == '(' && (isName(n) || n.kind == ctDQuoted)
		if !called || n.kind == ctWord && syntaxWords[n.text] {
			continue
		}
		f := sqlFunc{name: n.text, quoted: n.kind != ctWord}
		qualified := i > 0 && nodes[i-1].is(".")
		if qualified || !f.isScalar(a.dialect) || sqlfunc.ReturnsSet(f.name) {
			return f.name
		}
	}
	return ""
}

// upserts reports whether the INSERT span has an ON CONFLICT DO UPDATE or ON DUPLICATE KEY UPDATE clause,
// optional or not.
func upserts(span []condNode) bool {
	f := flat(span)
	for i := 1; i < len(f); i++ {
		if f[i-1].is("do") && f[i].is("update") || f[i-1].is("duplicate") && f[i].is("key") {
			return true
		}
	}
	return false
}

// hasSetOperation reports whether the query nodes combines queries (UNION, INTERSECT, EXCEPT, MINUS) at its
// top level, in a block or not.
func hasSetOperation(nodes []condNode) bool {
	return slices.ContainsFunc(flat(nodes), func(n condNode) bool {
		return n.is("union") || n.is("intersect") || n.is("except") || n.is("minus")
	})
}

// selectBody is what follows the SELECT keyword of the query src (after WITH queries, or in parentheses), and
// nil when src is not a single SELECT: a set operation, TABLE, or a query the analysis cannot read.
func selectBody(src []condNode) []condNode {
	if hasSetOperation(src) {
		return nil
	}
	if len(src) > 0 && isSubquery(src[0]) {
		return selectBody(src[0].kids)
	}
	if len(src) > 0 && src[0].is("with") { // the WITH queries are groups: the first SELECT at this level is the query
		src = src[min(len(src), clauseEnd(src, "select")):]
	}
	if len(src) == 0 || !src[0].is("select") {
		return nil
	}
	return src[1:]
}

// queryFiltered reports whether the SELECT whose body follows reads FROM <one table> WHERE <condition>, the
// condition filtering that table as an UPDATE's filters the table it changes. A join, a derived table or a
// SELECT without FROM does not.
func (a *writeAnalyzer) queryFiltered(body []condNode) bool {
	body = body[min(len(body), clauseEnd(body, "from")+1):]
	whereAt := clauseEnd(body, "where")
	q, n := target(body[:whereAt])
	if whereAt == len(body) || n == 0 || n != whereAt {
		return false
	}
	cond := body[whereAt+1:]
	return a.filters(cond[:setListEnd(cond, "group", "having", "window", "order", "limit", "on", "returning")], q, true)
}

// conflictKeyFixed reports whether each ON CONFLICT (...) clause of the upsert span (none of MySQL's) names a
// column to which the SELECT whose body follows gives a value (as filters reads one) through the column list
// cols: a row the upsert changes has the column of the new row it conflicts with, so it holds that value, as if
// an UPDATE compared the column with it. A block in either list counts as no proof: it moves the columns.
func (a *writeAnalyzer) conflictKeyFixed(cols, body, span []condNode) bool {
	list := stripWords(body[:clauseEnd(body, "from")], "all", "distinct")
	names, items := splitList(cols), splitList(list)
	if len(cols) == 0 || len(names) != len(items) || slices.ContainsFunc(cols, isBlockNode) ||
		slices.ContainsFunc(list, isBlockNode) {
		return false
	}
	fixed := map[string]bool{}
	for k, name := range names {
		item := items[k]
		if len(item) > 2 && item[len(item)-2].is("as") {
			item = item[:len(item)-2]
		}
		if len(name) == 1 && isName(name[0]) && a.value(item) {
			fixed[name[0].ident] = true
		}
	}
	f, clauses := flat(span), 0
	for i, n := range f {
		if !n.is("conflict") {
			continue
		}
		clauses++
		if i+1 == len(f) || f[i+1].group != '(' || !slices.ContainsFunc(splitList(f[i+1].kids), func(e []condNode) bool {
			return len(e) == 1 && isName(e[0]) && fixed[e[0].ident]
		}) {
			return false
		}
	}
	return clauses > 0
}

// checkWrites rejects a statement that has a write whose filter can disappear with absent options
// (unless allow), an allow that is not needed, and an UPDATE whose SET list is not valid for every
// combination of options. dialect is the dialect: of the configuration.
func checkWrites(cs *compiledStmt, dialect string, allow bool) error {
	unneeded := fmt.Errorf("statement %s: allow_unfiltered: true is not needed (no write of the statement can lose its filter with absent options): remove it", cs.Name)
	if !cs.hasBlocks() && cs.TotalSubs == 0 {
		if allow {
			return unneeded
		}
		return nil
	}
	a := &writeAnalyzer{f: familyOf(dialect), dialect: dialect, dynamic: cs.hasBlocks()}
	toks, err := a.f.lexBlock(nil, &cs.Root)
	unread := unreadStatement(toks)
	if err == nil && unread == "" && !slices.ContainsFunc(toks, func(t condTok) bool {
		return t.kind == ctWord && writeWords[t.text]
	}) {
		if allow {
			return unneeded
		}
		return nil
	}
	var tree []condNode
	if err == nil {
		tree, err = condTree(toks)
	}
	if err == nil && cs.hasBlocks() {
		_, err = a.f.checkBlockJoins(&cs.Root, nil)
	}
	if err != nil {
		// Unread text may hold a write, after a ';' as well: only allow_unfiltered accepts it.
		if allow && !cs.hasBlocks() {
			return nil
		}
		// allow_unfiltered accepts a lost filter, not a SET list that nothing has checked.
		hint := "rewrite it, or set allow_unfiltered: true"
		if cs.hasBlocks() {
			hint = "rewrite it"
		}
		return fmt.Errorf("statement %s: cannot analyze its writes (what each keeps filtering, and whether a SET list stays valid) when options are absent: %w; %s", cs.Name, err, hint)
	}
	if unread != "" {
		a.unfiltered(unread, "statement cannot be analyzed")
	}
	a.walk(tree)
	switch {
	case a.setErr != "":
		return fmt.Errorf("statement %s: %s", cs.Name, a.setErr)
	case a.why != "" && !allow:
		return fmt.Errorf("statement %s: %s, so a call without options could affect every row: keep such a condition outside the blocks (WHERE tenant_id = :tenant_id:int64 {?ByName: AND name = :name:string}), or set allow_unfiltered: true on the statement if that is intended", cs.Name, a.why)
	case a.why == "" && allow:
		return unneeded
	}
	return nil
}
