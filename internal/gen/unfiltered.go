package gen

// The guard against unfiltered writes.
//
// An absent option switches its block off, so a statement whose filter sits in blocks widens when a caller
// forgets one. For SELECT that is the point; for UPDATE and DELETE it can rewrite or empty a table. checkWrites
// therefore requires, of every UPDATE and DELETE (top level or data-modifying CTE) of a statement with
// optional blocks or composed queries, a condition that restricts it however the options fall:
//
//   - the WHERE keyword is outside every block;
//   - the WHERE clause, read as a boolean expression, has in each of its OR branches an AND operand that is
//     outside every block, that no block can turn into an alternative (a block next to it joins it with AND,
//     and no block adds an OR beside it), and that restricts rows: it names a column outside any subquery,
//     is not a comparison of an expression with itself, does not go through a composed query, a cursor or a
//     WITH query or derived table that has blocks, and, where the write joins tables, does not compare
//     columns with columns (a join condition).
//
// A write that reads other tables must also name a column of each table it changes, as <table>.<column>, in the
// condition or in the ON clause of an inner join, outside the blocks: else nothing ties its filter to that
// table's rows.
//
// A name that qualifies another (c.id) stands for what the query it is written in, or one around it, declares
// (a WITH query sees the names of the WITH queries beside it, not the aliases of the statement they belong to):
// what another query declares under the same name does not count against it. A bare name may be a column that
// any query of the statement returns, so it counts wherever it was declared, except where it only names
// something (FROM t c, UPDATE s.t).
//
// The analysis is lexical, so it errs on the side of rejecting: whatever it cannot read does not count. It
// guards against filters that options can take away, not against a condition written to be true for every row
// (id > 0 OR id <= 0): it does not decide what a condition matches.
// allow_unfiltered: true on the statement accepts the risk.
//
// It also rejects an UPDATE (or upsert) whose SET list is not valid SQL for every combination of options.

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/CAFxX/sqlgen/genrt"
)

type condTokKind uint8

const (
	ctWord     condTokKind = iota // keyword or unquoted identifier, lower-cased
	ctQuoted                      // quoted identifier, lower-cased without quotes
	ctDQuoted                     // SQLite and MySQL "...": a name or a string (columns, sql_mode ANSI_QUOTES)
	ctString                      // string literal
	ctNumber                      // numeric literal
	ctOp                          // operator or punctuation
	ctParam                       // a bound parameter (or another generated fragment)
	ctQuery                       // a composed sqlgen.Query
	ctSeek                        // a sqlgen.Seek cursor predicate (true on the first page)
	ctOpenBlk                     // start of an optional block (only before the tree is built)
	ctCloseBlk                    // end of an optional block (only before the tree is built)
)

type condTok struct {
	kind condTokKind
	text string
}

// condNode is a token, or (group != 0) a parenthesised '(', bracketed '[', CASE ... END 'c' or optional block
// '{' list of nodes.
type condNode struct {
	condTok
	group byte
	kids  []condNode
	scope *queryScope // non-nil for a group that is a query of its own (see isOwnQuery)
}

// queryScope holds the tainted names that one query declares.
type queryScope struct {
	withNames, aliases map[string]bool
	// inWith: the query is one of the WITH clause that starts the query around it, whose aliases it cannot see.
	inWith bool
}

func newScope(inWith bool) *queryScope {
	return &queryScope{withNames: map[string]bool{}, aliases: map[string]bool{}, inWith: inWith}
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
		case tokString, tokQuotedIdent:
			tok := condTok{ctString, s[i:end]}
			switch {
			case s[i] == '"' && (f.mysql || f.sqlite):
				tok = condTok{ctDQuoted, strings.ToLower(s[i+1 : end-1])}
			case kind == tokQuotedIdent:
				tok = condTok{ctQuoted, strings.ToLower(s[i+1 : end-1])}
			}
			out, i = append(out, tok), end
			continue
		}
		c := s[i]
		switch {
		case isSpaceByte(c):
			i++
		case c >= '0' && c <= '9' && (!f.mysql || mysqlNumber.MatchString(s[i:f.wordEnd(s, i)])) ||
			(c == '.' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9'):
			j := i + 1
			for j < len(s) && (isIdentContByte(s[j]) || s[j] == '.' ||
				((s[j] == '+' || s[j] == '-') && (s[j-1] == 'e' || s[j-1] == 'E') && !strings.HasPrefix(s[i:], "0x"))) {
				j++
			}
			out, i = append(out, condTok{ctNumber, strings.ToLower(s[i:j])}), j
		case isIdentContByte(c) || c >= 0x80: // of the digits, only those of a MySQL name such as 1c
			j := f.wordEnd(s, i)
			out, i = append(out, condTok{ctWord, strings.ToLower(s[i:j])}), j
		default:
			op := s[i : i+1]
			for _, o := range sqlOperators {
				if strings.HasPrefix(s[i:], o) {
					op = o
					break
				}
			}
			out, i = append(out, condTok{ctOp, op}), i+len(op)
		}
	}
	return out, nil
}

// mysqlNumber matches what MySQL reads as a number: any other word that starts with a digit is a name.
var mysqlNumber = regexp.MustCompile(`^([0-9]+([eE][0-9]*)?|0x[0-9a-fA-F]+|0b[01]+)$`)

// wordEnd is the end of the keyword or unquoted identifier that starts at s[i].
func (f sqlFamily) wordEnd(s string, i int) int {
	j := i + 1
	for j < len(s) && (isIdentContByte(s[j]) || s[j] >= 0x80 || (s[j] == '$' && !f.mysql)) {
		j++
	}
	return j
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
		case genrt.SlotScalar, genrt.SlotSlice, genrt.SlotTupleSlice, genrt.SlotOrder, genrt.SlotSelectCols:
			out = append(out, condTok{kind: ctParam, text: "?" + strconv.Itoa(sl.ParamIdx)})
		case genrt.SlotQuery:
			out = append(out, condTok{kind: ctQuery, text: "?query"})
		case genrt.SlotSeek:
			out = append(out, condTok{kind: ctSeek, text: "?seek"})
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
		before := stack[len(stack)-1].kids
		if isOwnQuery(before, top) {
			top.scope = newScope(followsAs(before) && before[0].is("with"))
		}
		add(top)
		return nil
	}
	dot := func(i int) bool { return i >= 0 && i < len(toks) && toks[i].kind == ctOp && toks[i].text == "." }
	for i, t := range toks {
		// Beside a "." a word is a name (match.id, t.end), also one that is read as more than that elsewhere.
		if t.kind == ctWord && (sqlComparisons[t.text] || sqlClauseAliases[t.text]) && (dot(i-1) || dot(i+1)) {
			t.kind = ctQuoted
		}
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

// anyNode reports whether pred holds for a node of the lists, at any depth.
func anyNode(nodes []condNode, pred func(condNode) bool) bool {
	return slices.ContainsFunc(nodes, func(n condNode) bool { return pred(n) || anyNode(n.kids, pred) })
}

func isBlockNode(n condNode) bool { return n.group == '{' }

func dynamicNode(n condNode) bool { return n.group == '{' || (n.group == 0 && n.kind == ctQuery) }

func isSubquery(n condNode) bool {
	if n.group != '(' || len(n.kids) == 0 {
		return false
	}
	first := n.kids[0]
	return first.is("select") || first.is("with") || first.is("values") || isSubquery(first)
}

// followsAs reports whether what comes after before is introduced by AS [NOT] [MATERIALIZED].
func followsAs(before []condNode) bool {
	k := len(before) - 1
	return k >= 0 && (before[k].is("as") || before[k].is("materialized"))
}

// isOwnQuery reports whether the group n, which follows before, is certainly a query whose table names and
// aliases cannot be referred to outside it: a subquery, or a data-modifying WITH query. Unlike isSubquery it
// leaves out ((SELECT ...) ...), which may be a join in parentheses, whose aliases the query around it sees.
func isOwnQuery(before []condNode, n condNode) bool {
	if n.group != '(' || len(n.kids) == 0 {
		return false
	}
	first := n.kids[0]
	if first.is("select") || first.is("with") || first.is("values") {
		return true
	}
	return followsAs(before) && (first.is("insert") || first.is("update") || first.is("delete") || first.is("merge"))
}

// isTableName reports whether n can be the table that an alias follows. The IGNORE and LOW_PRIORITY of MySQL's
// UPDATE are not: what follows them is the table.
func isTableName(n condNode) bool {
	return isName(n) && !n.is("ignore") && !n.is("low_priority") && !(n.kind == ctWord && sqlKeywords[n.text])
}

// onlyNames reports whether the name nodes[i] cannot refer to anything the statement declares: the name given
// by AS c, a table written with its schema (UPDATE s.t) or the alias after a table (UPDATE s.t c, JOIN (...) c).
func onlyNames(nodes []condNode, i int) bool {
	if i > 0 && nodes[i-1].is("as") {
		return true
	}
	schema := func(j int) int { // the start of the qualified name that ends at j
		for j >= 2 && nodes[j-1].is(".") {
			j -= 2
		}
		return j
	}
	j := schema(i)
	if j == i { // an alias follows a table: a derived one, or a name
		j--
		if j < 0 || !(nodes[j].group == '(' || isTableName(nodes[j])) {
			return false
		}
		j = schema(j)
	}
	if j == 0 {
		return false
	}
	before := nodes[j-1]
	return before.is("from") || before.is("join") || before.is("update") || before.is("using") || before.is("into") || before.is("only")
}

// sqlKeywords are the words of a condition that are not column names. A column that has one of these names
// counts when qualified (t.user). Engines take many of them as a table alias.
var sqlKeywords = setOf(strings.Fields(`all and any array as asymmetric at between binary both by case cast
	collate cross current_catalog current_date current_role current_schema current_time current_timestamp
	current_user default distinct div else end escape exists false for from full glob group having ilike in inner
	interval is isnull join lateral leading left like limit localtime localtimestamp match mod natural not
	notnull null of offset on only or order outer overlaps placing regexp returning right rlike row rownum
	select session_user similar some symmetric sysdate system_user then trailing true union unique unknown user
	using utc_date utc_time utc_timestamp values when where with xor zone`)...)

var sqlComparisons = setOf("=", "<>", "!=", "<", ">", "<=", ">=", "<=>", "is", "like", "ilike", "in", "between",
	"regexp", "rlike", "glob", "match", "similar")

func isComparison(n condNode) bool {
	return n.group == 0 && (n.kind == ctOp || n.kind == ctWord) && sqlComparisons[n.text]
}

// sqlClauseAliases are the words besides the comparisons that shape a statement here and that an engine takes
// as an alias.
var sqlClauseAliases = setOf("end", "values", "with")

var sqlIntervalUnits = setOf("microsecond", "second", "minute", "hour", "day", "week", "month", "quarter", "year")

var sqlTypeWords = setOf("precision", "varying", "with", "without", "time", "zone", "unsigned", "signed")

// columnRefs counts the column names of an expression outside its subqueries and CASE expressions.
func columnRefs(nodes []condNode) int {
	count := 0
	nextIs := func(i int, g byte) bool { return i+1 < len(nodes) && nodes[i+1].group == g }
	for i := 0; i < len(nodes); i++ {
		n := nodes[i]
		switch n.group {
		case '(':
			if isSubquery(n) {
				continue
			}
			kids, fn := n.kids, ""
			if i > 0 && nodes[i-1].group == 0 {
				fn = nodes[i-1].text
			}
			switch fn {
			case "cast", "convert": // the type is not a column
				if end := slices.IndexFunc(kids, func(k condNode) bool { return k.is("as") || k.is("using") || k.is(",") }); end >= 0 {
					kids = kids[:end]
				}
			case "extract": // neither is the field
				kids = kids[min(1, len(kids)):]
			}
			count += columnRefs(kids)
			continue
		case '[':
			count += columnRefs(n.kids)
			continue
		case 0:
		default:
			continue
		}
		switch n.kind {
		case ctWord, ctQuoted, ctDQuoted:
			qualified := false
			for i+2 < len(nodes) && nodes[i+1].is(".") && nodes[i+2].group == 0 {
				i, qualified = i+2, true
			}
			switch {
			case nextIs(i, '('): // a function, or a keyword before a list
			case qualified, n.kind == ctQuoted:
				count++
			case n.kind == ctDQuoted:
			case n.text == "collate":
				i++
			case n.text == "interval":
				i++
				if i+1 < len(nodes) && sqlIntervalUnits[nodes[i+1].text] {
					i++
				}
			case sqlKeywords[n.text]:
			case i+1 < len(nodes) && nodes[i+1].group == 0 && (nodes[i+1].kind == ctString || nodes[i+1].kind == ctDQuoted): // DATE '...', _utf8"..."
			default:
				count++
			}
		case ctOp:
			switch n.text {
			case "@": // a MySQL variable
				i++
			case "::": // a type name
				i++
				for i+2 < len(nodes) && nodes[i+1].is(".") {
					i += 2
				}
				for i+1 < len(nodes) && (nodes[i+1].group == '(' || nodes[i+1].group == '[' || sqlTypeWords[nodes[i+1].text]) {
					i++
				}
			}
		}
	}
	return count
}

// isName reports whether n can be (a part of) the name of a column or table.
func isName(n condNode) bool {
	return n.group == 0 && (n.kind == ctWord || n.kind == ctQuoted || n.kind == ctDQuoted)
}

// spell writes an expression for comparison, dropping parentheses around a whole side and the qualifiers of
// names (t.id compared with id is, as far as can be told, a column compared with itself).
func spell(nodes []condNode) string {
	for len(nodes) == 1 && nodes[0].group == '(' {
		nodes = nodes[0].kids
	}
	var b strings.Builder
	var walk func([]condNode)
	walk = func(nodes []condNode) {
		for i := 0; i < len(nodes); i++ {
			n := nodes[i]
			if isName(n) && i+1 < len(nodes) && nodes[i+1].is(".") {
				i++
				continue
			}
			if n.group == 0 {
				b.WriteString(n.text)
				b.WriteByte(' ')
				continue
			}
			b.WriteByte(n.group)
			walk(n.kids)
			b.WriteByte(';')
		}
	}
	walk(nodes)
	return b.String()
}

type writeAnalyzer struct {
	f sqlFamily
	// tainted holds the names of WITH queries and derived tables that have optional blocks or composed
	// queries; scopes those of the query being read and of the queries around it, outermost first.
	tainted map[string]bool
	scopes  []*queryScope
	dynamic bool // the statement has optional blocks
	// why is the reason the first write that can lose its filter can; setErr the first invalid SET list.
	why    string
	setErr string
	writes int
	prev   [2]string // the two previous tokens in text order, blocks transparent
}

func (a *writeAnalyzer) isAnd(n condNode) bool { return n.is("and") || (a.f.mysql && n.is("&&")) }
func (a *writeAnalyzer) isOr(n condNode) bool  { return n.is("or") || (a.f.mysql && n.is("||")) }
func (a *writeAnalyzer) isXor(n condNode) bool { return a.f.mysql && n.is("xor") }

// restricts reports whether the boolean expression nodes (negated: its negation) restricts rows whatever the
// options. joined: the write reads more than the table it changes.
func (a *writeAnalyzer) restricts(nodes []condNode, negated, joined bool) bool {
	for _, n := range nodes {
		if n.group == '{' && (negated || slices.ContainsFunc(n.kids, func(k condNode) bool { return a.isOr(k) || a.isXor(k) })) {
			return false // a block that adds an alternative
		}
	}
	if slices.ContainsFunc(nodes, a.isXor) {
		return false
	}
	branches := a.branches(nodes)
	// Every branch of an OR must restrict; of a negated OR (an AND of negations) one is enough.
	for _, br := range branches {
		if a.restrictsAll(br, negated, joined) == negated {
			return negated
		}
	}
	return !negated
}

// branches splits an expression at its ORs.
func (a *writeAnalyzer) branches(nodes []condNode) (out [][]condNode) {
	start := 0
	for i, n := range nodes {
		if a.isOr(n) {
			out, start = append(out, nodes[start:i]), i+1
		}
	}
	return append(out, nodes[start:])
}

// operands splits an expression without OR at its ANDs, other than those of BETWEEN.
func (a *writeAnalyzer) operands(nodes []condNode) (out [][]condNode) {
	start, between := 0, 0
	for i, n := range nodes {
		switch {
		case n.is("between"):
			between++
		case a.isAnd(n) && between > 0:
			between--
		case a.isAnd(n):
			out, start = append(out, nodes[start:i]), i+1
		}
	}
	return append(out, nodes[start:])
}

// names reports whether the nodes outside optional blocks name a column of one of the tables, qualified. In a
// subquery that may give the name to something of its own (FROM flags AS t) it does not mean the outer table.
func names(nodes []condNode, tables []string) bool {
	for i, n := range nodes {
		if n.group != 0 && n.group != '{' {
			inner := tables
			if isSubquery(n) {
				inner = slices.DeleteFunc(slices.Clone(tables), func(t string) bool { return mayDeclare(n.kids, t) })
			}
			if names(n.kids, inner) {
				return true
			}
		}
		if isName(n) && i+1 < len(nodes) && nodes[i+1].is(".") && slices.Contains(tables, n.text) {
			return true
		}
	}
	return false
}

// mayDeclare reports whether name appears other than as the qualifier of a column: it may then be a table or an
// alias of the subquery nodes. A qualified name counts when it follows what precedes a table (FROM s.t).
func mayDeclare(nodes []condNode, name string) bool {
	for i, n := range nodes {
		if n.group != 0 && mayDeclare(n.kids, name) {
			return true
		}
		if !isName(n) || n.text != name || (i+1 < len(nodes) && nodes[i+1].is(".")) {
			continue
		}
		j := i
		for j >= 2 && nodes[j-1].is(".") {
			j -= 2
		}
		if j == i || (j > 0 && (nodes[j-1].is("from") || nodes[j-1].is("join") || nodes[j-1].is(","))) {
			return true
		}
	}
	return false
}

// everyBranch reports whether every OR branch of the condition has an AND operand for which has holds, looking
// into parentheses. No block may add an alternative.
func (a *writeAnalyzer) everyBranch(nodes []condNode, has func(op []condNode) bool) bool {
	alternative := func(n condNode) bool { return a.isOr(n) || a.isXor(n) }
	if slices.ContainsFunc(nodes, a.isXor) ||
		slices.ContainsFunc(nodes, func(n condNode) bool { return n.group == '{' && slices.ContainsFunc(n.kids, alternative) }) {
		return false
	}
	for _, br := range a.branches(nodes) {
		if !slices.ContainsFunc(a.operands(br), func(op []condNode) bool {
			if len(op) == 1 && op[0].group == '(' && !isSubquery(op[0]) {
				return a.everyBranch(op[0].kids, has)
			}
			return has(op)
		}) {
			return false
		}
	}
	return true
}

// tied reports whether every OR branch of the condition restricts rows by a column of the changed table, named
// outside blocks.
func (a *writeAnalyzer) tied(nodes []condNode, tables []string) bool {
	return a.everyBranch(nodes, func(op []condNode) bool { return names(op, tables) && a.restrictsOperand(op, false, false) })
}

// joinedOn reports whether the ON clause of one of the joins of head names one of the tables in every OR branch.
func (a *writeAnalyzer) joinedOn(head []condNode, tables []string) bool {
	ends := func(n condNode) bool {
		return n.is("join") || n.is("straight_join") || n.is("inner") || n.is("cross") || n.is("natural") || n.is(",") || n.is("on")
	}
	for i, n := range head {
		if !n.is("on") {
			continue
		}
		clause := head[i+1:]
		if end := slices.IndexFunc(clause, ends); end >= 0 {
			clause = clause[:end]
		}
		if a.everyBranch(clause, func(op []condNode) bool { return len(op) > 0 && !op[0].is("not") && names(op, tables) }) {
			return true
		}
	}
	return false
}

// sqlAfterTarget are the words that can follow the name of a table that an UPDATE or DELETE changes; any other
// word there is its alias, whatever it means elsewhere.
var sqlAfterTarget = setOf("cross", "from", "inner", "join", "left", "natural", "not", "partition", "right", "set",
	"straight_join", "using")

// changedTables are the names by which the columns of the table an UPDATE or DELETE changes can be qualified:
// its alias or name (several for a multi-table DELETE). head is the text after the verb.
func changedTables(head []condNode) []string {
	i := 0
	for i < len(head) && (head[i].is("low_priority") || head[i].is("quick") || head[i].is("ignore") || head[i].is("only") ||
		head[i].is("or") || head[i].is("rollback") || head[i].is("abort") || head[i].is("replace") || head[i].is("fail")) {
		i++
	}
	if i < len(head) && head[i].is("from") {
		i++
		if i < len(head) && head[i].is("only") {
			i++
		}
	}
	var out []string
	for i < len(head) && isName(head[i]) {
		name := head[i].text
		for i++; i+1 < len(head) && head[i].is("."); i += 2 {
			if isName(head[i+1]) { // not the .* of a multi-table DELETE
				name = head[i+1].text
			}
		}
		as := i < len(head) && head[i].is("as")
		if as {
			i++
		}
		if i < len(head) && isName(head[i]) && (as || !(head[i].kind == ctWord && sqlAfterTarget[head[i].text])) {
			name = head[i].text
			i++
		}
		out = append(out, name)
		if i >= len(head) || !head[i].is(",") {
			break
		}
		i++
	}
	return out
}

// restrictsAll is restricts for an expression without OR: an AND of operands.
func (a *writeAnalyzer) restrictsAll(nodes []condNode, negated, joined bool) bool {
	for _, op := range a.operands(nodes) {
		if a.restrictsOperand(op, negated, joined) != negated {
			return !negated
		}
	}
	return negated
}

// restrictsOperand strips from an AND operand the blocks that are further operands (those before it end with
// AND, those after it start with AND, or with a clause that ends the condition).
func (a *writeAnalyzer) restrictsOperand(nodes []condNode, negated, joined bool) bool {
	for len(nodes) > 0 && nodes[0].group == '{' {
		kids := nodes[0].kids
		if len(kids) == 0 || !a.isAnd(kids[len(kids)-1]) {
			return false
		}
		nodes = nodes[1:]
	}
	for len(nodes) > 0 && nodes[len(nodes)-1].group == '{' {
		kids := nodes[len(nodes)-1].kids
		if len(kids) == 0 || !(a.isAnd(kids[0]) || kids[0].is("order") || kids[0].is("limit") || kids[0].is("returning")) {
			return false
		}
		nodes = nodes[:len(nodes)-1]
	}
	if len(nodes) == 0 || slices.ContainsFunc(nodes, isBlockNode) {
		return false
	}
	return a.restrictsAtom(nodes, negated, joined)
}

func (a *writeAnalyzer) restrictsAtom(nodes []condNode, negated, joined bool) bool {
	if len(nodes) > 1 && nodes[0].is("not") {
		return a.restrictsAtom(nodes[1:], !negated, joined)
	}
	if a.f.mysql && nodes[0].is("!") { // binds tighter than a comparison
		return len(nodes) == 2 && nodes[1].group == '(' && a.restrictsAtom(nodes[1:], !negated, joined)
	}
	if len(nodes) == 1 && nodes[0].group == '(' && !isSubquery(nodes[0]) {
		return a.restricts(nodes[0].kids, negated, joined)
	}
	if a.anyTainted(nodes) || anyNode(nodes, func(n condNode) bool { return n.group == 0 && n.kind == ctSeek }) {
		return false
	}
	// A boolean nested inside a larger expression, as in (x OR TRUE) IS TRUE, is not followed.
	var nested func([]condNode) bool
	nested = func(list []condNode) bool {
		return slices.ContainsFunc(list, func(n condNode) bool {
			if n.group != '(' && n.group != '[' || isSubquery(n) {
				return false
			}
			return slices.ContainsFunc(n.kids, func(k condNode) bool {
				return a.isAnd(k) || a.isOr(k) || a.isXor(k) || k.is("not") || isComparison(k)
			}) || nested(n.kids)
		})
	}
	if nested(nodes) {
		return false
	}
	at := -1
	for i, n := range nodes {
		if isComparison(n) {
			if at >= 0 {
				return false // x IS NULL IS NOT NULL
			}
			at = i
		}
	}
	if at < 0 {
		return columnRefs(nodes) > 0
	}
	lhs, rhs := nodes[:at], nodes[at+1:]
	if len(lhs) > 0 && lhs[len(lhs)-1].is("not") {
		lhs = lhs[:len(lhs)-1]
	}
	if nodes[at].is("is") {
		if len(rhs) > 0 && rhs[0].is("not") {
			rhs = rhs[1:]
		}
		if len(rhs) > 1 && rhs[0].is("distinct") && rhs[1].is("from") {
			rhs = rhs[2:]
		}
	}
	if spell(lhs) == spell(rhs) {
		return false // x = x
	}
	l, r := columnRefs(lhs), columnRefs(rhs)
	return l+r > 0 && !(joined && l > 0 && r > 0)
}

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
	a.writes++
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
	// A write that reads other tables (UPDATE ... FROM, DELETE ... USING, joins, table lists).
	var joins func([]condNode) bool
	joins = func(list []condNode) bool {
		return slices.ContainsFunc(list, func(n condNode) bool {
			return n.is("join") || n.is("straight_join") || n.is("using") || n.is(",") || (n.group == '{' && joins(n.kids))
		})
	}
	var joined bool
	if verb == "update" {
		optionalFrom := func(n condNode) bool { return n.group == '{' && len(n.kids) > 0 && n.kids[0].is("from") }
		after := span[setAt+1 : whereAt]
		joined = joins(span[:setAt]) || clauseEnd(after, "from") < len(after) || slices.ContainsFunc(after, optionalFrom)
	} else {
		joined = joins(span[:whereAt])
	}
	cond := span[whereAt+1:]
	cond = cond[:clauseEnd(cond, "returning", "order", "limit")]
	if !a.restricts(cond, false, joined) {
		a.unfiltered(verb, "has no condition outside the optional blocks that restricts it however the options fall (a column compared in a way that is not constant, not through a composed query, and not only a join condition)")
		return
	}
	if !joined {
		return
	}
	headEnd := whereAt
	if verb == "update" {
		headEnd = setAt
	}
	tables := changedTables(span[:headEnd])
	head := span[:headEnd]
	on := clauseEnd(head, "on")
	// The ON clause of an outer join does not exclude rows of the table it preserves.
	if anyNode(head, func(n condNode) bool { return n.is("left") || n.is("right") || n.is("full") || n.is("outer") }) {
		on = len(head)
	}
	for _, table := range tables {
		if one := []string{table}; !a.joinedOn(head[on:], one) && !a.tied(cond, one) {
			a.unfiltered(verb, "reads other tables, and nothing outside the optional blocks ties its filter to the table it changes: restrict a column written as "+table+".<column>")
			return
		}
	}
	if len(tables) == 0 {
		a.unfiltered(verb, "reads other tables, and the table it changes cannot be told")
	}
}

// walk finds the writes of a node list.
func (a *writeAnalyzer) walk(nodes []condNode) {
	for i, n := range nodes {
		if n.group != 0 {
			if n.group != '{' {
				a.prev = [2]string{"(", a.prev[0]}
			}
			leave := a.enter(n)
			a.walk(n.kids)
			leave()
			if n.group != '{' {
				a.prev = [2]string{")", a.prev[0]}
			}
			continue
		}
		if n.is("update") || n.is("delete") {
			switch p := a.prev[0]; {
			case p == "do" || (p == "key" && a.prev[1] == "duplicate"): // an upsert changes the conflicting row only
				if a.dynamic && n.is("update") {
					list := nodes[i+1:]
					if p == "do" {
						list = list[min(len(list), clauseEnd(list, "set")+1):]
					}
					a.checkSet(list, "where", "returning")
				}
			case p == "for" || p == "key" || p == "on" || p == "then" || p == ".": // a lock clause, a MERGE action
			default:
				a.write(n.text, nodes[i+1:])
			}
		}
		if n.is("merge") && (a.prev[0] == "" || a.prev[0] == ")") {
			a.writes++
			a.unfiltered("merge", "cannot be analyzed")
		}
		a.prev = [2]string{n.text, a.prev[0]}
	}
}

// enter makes what n declares visible while its kids are read, until leave is called.
func (a *writeAnalyzer) enter(n condNode) (leave func()) {
	if n.scope == nil {
		return func() {}
	}
	a.scopes = append(a.scopes, n.scope)
	return func() { a.scopes = a.scopes[:len(a.scopes)-1] }
}

// canQualify reports whether name, qualifying another here, can stand for something tainted.
func (a *writeAnalyzer) canQualify(name string) bool {
	hidden := false // the scope at hand is the one around a query of its WITH clause
	for i := len(a.scopes) - 1; i >= 0; i-- {
		s := a.scopes[i]
		if s.withNames[name] || (!hidden && s.aliases[name]) {
			return true
		}
		hidden = s.inWith
	}
	return false
}

// nameOf returns what n names where it can be a name: SQLite also takes a '...' string for a table or an alias.
func (a *writeAnalyzer) nameOf(n condNode) (string, bool) {
	if a.f.sqlite && n.group == 0 && n.kind == ctString {
		return strings.ToLower(n.text[1 : len(n.text)-1]), true
	}
	return n.text, isName(n)
}

// isTainted reports whether nodes[i] is, or holds, an optional block, a composed query or a name that may stand
// for something that has one.
func (a *writeAnalyzer) isTainted(nodes []condNode, i int) bool {
	n := nodes[i]
	switch {
	case dynamicNode(n):
		return true
	case n.group != 0:
		defer a.enter(n)()
		return a.anyTainted(n.kids)
	}
	name, ok := a.nameOf(n)
	switch {
	case !ok:
		return false
	case i+1 < len(nodes) && nodes[i+1].is("."):
		return a.canQualify(name)
	}
	return a.tainted[name] && !onlyNames(nodes, i)
}

func (a *writeAnalyzer) anyTainted(nodes []condNode) bool {
	for i := range nodes {
		if a.isTainted(nodes, i) {
			return true
		}
	}
	return false
}

// A word of these after a WITH query starts the statement the WITH belongs to: it is not an alias.
var sqlStatementVerbs = setOf("delete", "insert", "merge", "replace", "table", "update")

// taint collects the names under which a list with optional blocks or composed queries is referred to: WITH
// queries, derived tables, and the aliases of those names. It reports whether it added one.
func (a *writeAnalyzer) taint(nodes []condNode) bool {
	added := false
	// declared: the position is that of a WITH query's name. There and after AS a word of sqlKeywords is a name.
	// Elsewhere it may be the keyword that follows a source (FROM c WHERE, ... LIKE), so it is taken for an alias
	// only where it qualifies a name, as an alias does (user.id).
	mark := func(i int, declared bool) {
		if i < 0 || i >= len(nodes) {
			return
		}
		name, ok := a.nameOf(nodes[i])
		if !ok {
			return
		}
		scope := a.scopes[len(a.scopes)-1]
		here := scope.aliases
		if declared {
			here = scope.withNames
		}
		if !here[name] {
			here[name], added = true, true
		}
		keyword := nodes[i].kind == ctWord && sqlKeywords[name]
		if (!keyword || declared || (i > 0 && nodes[i-1].is("as"))) && !a.tainted[name] {
			a.tainted[name], added = true, true
		}
	}
	for i, n := range nodes {
		if n.group != 0 {
			leave := a.enter(n)
			added = a.taint(n.kids) || added
			leave()
		}
		if n.group != 0 && n.group != '(' || !a.isTainted(nodes, i) {
			continue
		}
		if n.group == '(' { // name AS [NOT] [MATERIALIZED] (...), name (columns) AS (...)
			k := i - 1
			for k >= 0 && (nodes[k].is("materialized") || nodes[k].is("not")) {
				k--
			}
			if k >= 0 && nodes[k].is("as") {
				k--
				if k >= 0 && nodes[k].group == '(' {
					k--
				}
				mark(k, true)
				if i+1 < len(nodes) && nodes[i+1].group == 0 && nodes[i+1].kind == ctWord && sqlStatementVerbs[nodes[i+1].text] {
					continue
				}
			}
		}
		if i+1 < len(nodes) && nodes[i+1].is("as") { // (...) AS alias
			mark(i+2, false)
		} else {
			mark(i+1, false)
		}
	}
	return added
}

// checkWrites rejects a statement that has an UPDATE or DELETE whose filter can disappear with absent options
// (unless allow), an allow that is not needed, and an UPDATE whose SET list is not valid for every
// combination of options. dialect is the dialect: of the configuration.
func checkWrites(cs *compiledStmt, dialect string, allow bool) error {
	unneeded := fmt.Errorf("statement %s: allow_unfiltered: true is not needed (no UPDATE or DELETE of the statement can lose its filter with absent options): remove it", cs.Name)
	if !cs.hasBlocks() && cs.TotalSubs == 0 {
		if allow {
			return unneeded
		}
		return nil
	}
	a := &writeAnalyzer{f: familyOf(dialect), tainted: map[string]bool{}, dynamic: cs.hasBlocks()}
	toks, err := a.f.lexBlock(nil, &cs.Root)
	if err == nil && !slices.ContainsFunc(toks, func(t condTok) bool {
		return t.kind == ctWord && (t.text == "update" || t.text == "delete" || t.text == "merge")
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
		switch {
		case cs.StmtVerb == genrt.VerbSelect && !a.f.postgres: // no dialect but PostgreSQL's writes inside a SELECT
			if allow {
				return unneeded
			}
			return nil
		case allow && !cs.hasBlocks():
			return nil
		}
		// allow_unfiltered accepts a lost filter, not a SET list that nothing has checked.
		hint := "rewrite it, or set allow_unfiltered: true"
		if cs.hasBlocks() {
			hint = "rewrite it"
		}
		return fmt.Errorf("statement %s: cannot analyze its writes (what an UPDATE or DELETE keeps filtering, and whether a SET list stays valid) when options are absent: %w; %s", cs.Name, err, hint)
	}
	a.scopes = []*queryScope{newScope(false)}
	for a.taint(tree) {
	}
	a.walk(tree)
	switch {
	case a.setErr != "":
		return fmt.Errorf("statement %s: %s", cs.Name, a.setErr)
	case a.why != "" && !allow:
		return fmt.Errorf("statement %s: %s, so a call without options could affect every row: keep a restricting condition outside the blocks (WHERE tenant_id = :tenant_id:int64 {?ByName: AND name = :name:string}), or set allow_unfiltered: true on the statement if that is intended", cs.Name, a.why)
	case a.why == "" && allow:
		return unneeded
	}
	return nil
}
