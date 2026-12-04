package sqlgen

import (
	"fmt"
	"slices"
	"strings"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/internal/sqlfunc"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// The function calls of a chunked statement. An aggregate call makes a statement return one row for all the
// rows it reads, so a chunked one would return a row per chunk. The engines accept an aggregate of a
// statement's own level only in its select list (everywhere else they refuse it, or it is in a clause that
// already prevents chunking: HAVING, ORDER BY). So every call of the select list of a SELECT must be known not
// to be an aggregate: a function of sqlfunc's scalar set, or one the statement lists in scalar_functions:.
// Anything else, a user function, a qualified or quoted name, a built-in sqlgen does not list, counts as a
// possible aggregate.
//
// An aggregate inside a sub-query of the select list belongs to the statement when the columns it takes
// (arguments, FILTER and WITHIN GROUP) are all the statement's. sqlgen knows no table's columns, so it takes the
// aggregate to be the sub-query's own only when the sub-query has a FROM and every column it takes is qualified
// by a name that
//   - the sub-query's FROM gives a table, spelled as there, and
//   - the FROM of the statement does not use at all. This is what keeps the statement's columns out, however
//     the sub-query's FROM reads: a qualified column can be the statement's only if the statement's FROM has its
//     qualifier, and MySQL, MariaDB and SQLite do take t.n from an outer t when the inner t has no column n.
// Anything it cannot read refuses.

// sqlFunc is the name of a called function.
type sqlFunc struct {
	key    string // as scalar_functions: lists it: unquoted words in lower case, quoted ones as written
	schema string // unquoted; "" when unqualified (PostgreSQL's pg_catalog counts as unqualified)
	name   string // unquoted
	quoted bool   // the name is a quoted identifier
}

// isNameTok: a word (which in the MySQL family may start with a digit) or a quoted identifier.
func isNameTok(t dtok) bool { return t.kind == dtWord || t.kind == dtName }

func isDotTok(t dtok) bool { return t.kind == dtOp && t.text == "." }

// unquoteName returns the identifier a name token stands for.
func unquoteName(t dtok, dialect string) string {
	s := t.text
	if t.kind == dtWord && dialect == "postgres" {
		s = lowerASCII(t.raw) // PostgreSQL folds only the ASCII letters of an unquoted name
	}
	if t.kind == dtName && len(s) >= 2 {
		q := s[len(s)-1:]
		s = strings.ReplaceAll(s[1:len(s)-1], q+q, q)
		if dialect == "mysql" || dialect == "mariadb" || dialect == "sqlite" {
			s = strings.ToLower(s) // function names are case-insensitive there
		}
	}
	return s
}

// lowerASCII lowercases the ASCII letters of s only.
func lowerASCII(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

// funcName builds the sqlFunc of the name tokens parts ([schema .] name, the dots left out).
func funcName(parts []dtok, dialect string) sqlFunc {
	texts := make([]string, len(parts))
	for i, p := range parts {
		texts[i] = p.text
	}
	last := parts[len(parts)-1]
	f := sqlFunc{key: strings.Join(texts, "."), name: unquoteName(last, dialect), quoted: last.kind == dtName}
	if len(parts) > 1 {
		f.schema = unquoteName(parts[len(parts)-2], dialect) // of database.schema.name, the schema
		if f.schema == "pg_catalog" && (dialect == "postgres" || dialect == "cockroachdb" || dialect == "") {
			f.schema = ""
		}
	}
	return f
}

func (f sqlFunc) isAggregate(dialect string) bool {
	return f.schema == "" && sqlfunc.IsAggregate(dialect, f.name)
}

func (f sqlFunc) isScalar(dialect string) bool {
	return f.schema == "" && !f.quoted && sqlfunc.IsScalar(dialect, f.name)
}

// parseFuncName reads one entry of scalar_functions: ([schema.]name, quoted as in the SQL).
func parseFuncName(s, dialect string) (sqlFunc, bool) {
	toks := lexDecompSQL(lexerFor(dialect), nil, s)
	if len(toks)%2 == 0 {
		return sqlFunc{}, false
	}
	var parts []dtok
	for i, t := range toks {
		if i%2 == 0 && isNameTok(t) {
			parts = append(parts, t)
		} else if i%2 == 0 || !isDotTok(t) {
			return sqlFunc{}, false
		}
	}
	return funcName(parts, dialect), true
}

// syntaxWords are the words that can stand before "(" without calling a function.
var syntaxWords = setOf(
	"all", "and", "any", "array", "as", "asymmetric", "between", "both", "case", "distinct", "else", "end",
	"except", "exists", "for", "from", "group", "having", "ilike", "in", "intersect", "interval", "into", "is",
	"join", "lateral", "leading", "like", "limit", "not", "offset", "on", "or", "order", "placing", "returning",
	"row", "select", "similar", "some", "symmetric", "then", "trailing", "union", "using", "values", "when",
	"where", "window", "with",
)

// mySyntaxWords are the MySQL family's further operators.
var mySyntaxWords = setOf("binary", "div", "regexp", "rlike", "xor")

// The words that, unquoted and not before "(" or a string, are no column in the arguments of a call: anywhere,
// or only after an operand, where no column can stand. The value: the word ends an operand.
var (
	argWords = map[string]bool{"all": false, "case": false, "distinct": false, "else": false, "from": false, "order": false,
		"then": false, "when": false, "where": false,
		"null": true, "true": true, "false": true, "current_date": true, "current_time": true, "current_timestamp": true}
	argInfixWords = map[string]bool{"and": false, "as": false, "between": false, "collate": false, "div": false, "for": false,
		"ilike": false, "in": false, "is": false, "like": false, "mod": false, "nulls": false, "or": false, "regexp": false,
		"rlike": false, "similar": false, "xor": false,
		"asc": true, "desc": true, "end": true}
)

// callCheck walks the select list of a statement.
type callCheck struct {
	toks     []dtok
	match    []int // the matching parenthesis of every open / close token
	dialect  string
	outer    int             // the FROM of the statement's own SELECT, -1 without one
	declared map[string]bool // the keys of scalar_functions:
	used     map[string]bool // the declared keys the statement needs to be chunked
	calls    []plan.Call     // what sqlgen-verify looks up in the catalog
}

func (w *callCheck) word(i int, s string) bool {
	return i >= 0 && i < len(w.toks) && w.toks[i].kind == dtWord && w.toks[i].text == s
}

func (w *callCheck) isSyntaxWord(i int) bool {
	t := w.toks[i].text
	my := w.dialect == "mysql" || w.dialect == "mariadb"
	switch t { // words that some engine lets a user's aggregate be named after
	case "like", "ilike", "is", "similar", "join":
		if w.startsExpression(i) {
			return false // an infix word where no operand precedes it
		}
	case "lateral":
		return w.word(i+2, "select") || w.word(i+2, "with") || w.word(i+2, "values") || w.toks[i+2].kind == dtOpen
	}
	if my {
		switch t { // PostgreSQL's words, free names on MariaDB
		case "array", "asymmetric", "ilike", "placing", "similar", "symmetric":
			return false
		}
	}
	if syntaxWords[t] || my && mySyntaxWords[t] {
		return true
	}
	switch t { // words that are operators or clauses only after another one
	case "zone":
		return w.word(i-1, "time") // AT TIME ZONE (...)
	case "to":
		return w.word(i-1, "similar")
	case "of":
		return w.word(i-1, "member")
	case "materialized":
		return w.word(i-1, "as") || w.word(i-1, "not")
	case "by":
		return w.word(i-1, "order") || w.word(i-1, "group") || w.word(i-1, "partition")
	case "index", "key": // MySQL's index hints
		return w.word(i-1, "use") || w.word(i-1, "force") || w.word(i-1, "ignore")
	}
	return false
}

// startsExpression reports whether an expression starts at toks[i]: no operand can precede it.
func (w *callCheck) startsExpression(i int) bool {
	if i == 0 {
		return true
	}
	switch p := w.toks[i-1]; p.kind {
	case dtOpen, dtComma:
		return true
	case dtClose:
		return w.closesDistinctOn(i - 1)
	case dtOp:
		return p.text != "." && !strings.HasSuffix(p.text, "]")
	case dtWord:
		switch p.text {
		case "select", "all", "case", "when", "then", "else", "and", "or":
			return true
		case "not":
			return w.startsExpression(i - 1)
		case "distinct", "from", "in", "where", "on", "having", "limit":
			return w.keyword(i-1, p.text) // IS DISTINCT FROM, ...; t.from is a column
		case "for", "placing", "offset": // on the MySQL family a column, or FOR JOIN of an index hint
			return w.postgres() && w.keyword(i-1, p.text)
		case "like", "ilike", "similar", "between", "escape": // an operator where an operand precedes it, else a column
			return w.keyword(i-1, p.text) && !w.startsExpression(i-1)
		case "to":
			return w.word(i-2, "similar")
		case "symmetric", "asymmetric":
			return w.word(i-2, "between")
		case "zone":
			return w.word(i-2, "time") && w.word(i-3, "at")
		case "by":
			return w.word(i-2, "order") || w.word(i-2, "group") || w.word(i-2, "partition")
		case "both", "leading", "trailing": // of trim(
			return i >= 2 && w.toks[i-2].kind == dtOpen
		}
	}
	return false
}

// closesDistinctOn reports whether toks[i], a closing parenthesis, ends DISTINCT ON (...): an expression follows.
func (w *callCheck) closesDistinctOn(i int) bool {
	open := w.match[i]
	return w.word(open-1, "on") && w.word(open-2, "distinct")
}

// isTypeName reports whether the name starting at toks[i] is a type (after "::" or AS, as in CAST).
func (w *callCheck) isTypeName(i int) bool {
	if i == 0 {
		return false
	}
	if p := w.toks[i-1]; p.kind == dtOp && strings.HasSuffix(p.text, "::") || w.word(i-1, "as") {
		return true
	}
	return w.word(i, "precision") && w.word(i-1, "double") ||
		w.word(i, "varying") && (w.word(i-1, "character") || w.word(i-1, "char") || w.word(i-1, "bit") || w.word(i-1, "nchar"))
}

// funcAt returns the function that the parenthesis at toks[open] calls, if it is a call.
func (w *callCheck) funcAt(open int) (sqlFunc, bool) {
	j := open - 1
	if j < 0 || !isNameTok(w.toks[j]) {
		return sqlFunc{}, false
	}
	first := j
	parts := []dtok{w.toks[j]}
	for first >= 2 && isDotTok(w.toks[first-1]) && isNameTok(w.toks[first-2]) {
		first -= 2
		parts = append(parts, w.toks[first])
	}
	slices.Reverse(parts)
	dotted := first > 0 && isDotTok(w.toks[first-1]) // (x).f(...): something that is not a name qualifies it
	switch {
	case !dotted && len(parts) == 1 && parts[0].kind == dtWord && w.isSyntaxWord(j):
		return sqlFunc{}, false
	case w.isTypeName(first):
		return sqlFunc{}, false
	case first > 0 && w.toks[first-1].kind == dtClose && !w.closesDistinctOn(first-1):
		return sqlFunc{}, false // an alias without AS and its column list, (...) v(a, b), or a clause: f(x) filter (
	}
	if e := w.match[open] + 1; w.word(e, "as") {
		// WITH name(columns) AS [[NOT] MATERIALIZED] (...); f(x) AS materialized is a call and its alias
		b := e + 1
		if w.word(b, "not") && w.word(b+1, "materialized") {
			b += 2
		} else if w.word(b, "materialized") {
			b++
		}
		if b < len(w.toks) && w.toks[b].kind == dtOpen {
			return sqlFunc{}, false
		}
	}
	f := funcName(parts, w.dialect)
	if dotted {
		f.schema, f.key = "?", "."+f.key
	}
	return f, true
}

// isString reports whether toks[i] is a string literal.
func (w *callCheck) isString(i int) bool {
	return w.toks[i].kind == dtValue && w.toks[i].text == "" && w.toks[i].raw != ""
}

// keyword reports whether toks[i] is the word s and not a name after "." or AS.
func (w *callCheck) keyword(i int, s string) bool {
	return w.word(i, s) && !(i > 0 && isDotTok(w.toks[i-1])) && !w.word(i-1, "as")
}

// selectList returns the token range of the select list of the statement's own SELECT.
func (w *callCheck) selectList() (lo, hi int, ok bool) {
	lo = -1
	for i := 0; i < len(w.toks); i++ {
		t := w.toks[i]
		if t.kind == dtOpen {
			i = w.match[i]
			continue
		}
		switch {
		case lo < 0:
			if w.keyword(i, "select") {
				lo = i + 1
			}
		case w.keyword(i, "where") || w.keyword(i, "from") && !w.word(i-1, "distinct"):
			return lo, i, true
		}
	}
	return lo, len(w.toks), lo >= 0
}

// walk checks the calls of toks[lo:hi]; sub is the parenthesis of the innermost sub-query holding them, -1
// when they belong to the select list itself. It returns why the statement cannot be chunked, or "".
func (w *callCheck) walk(lo, hi, sub int) string {
	for i := lo; i < hi; i++ {
		t := w.toks[i]
		switch {
		case t.kind == dtOpen:
			// A window call, f() OVER, is reported for its OVER below, whatever f is.
			if f, ok := w.funcAt(i); ok && !(sub < 0 && w.word(w.match[i]+1, "over")) {
				if why := w.call(f, i, sub); why != "" {
					return why
				}
			}
			inner := sub
			if w.word(i+1, "select") || w.word(i+1, "with") {
				inner = i
			}
			if why := w.walk(i+1, w.match[i], inner); why != "" {
				return why
			}
			i = w.match[i]
		case isNameTok(t) && i > 0 && isDotTok(w.toks[i-1]) && w.postgres():
			if why := w.attribute(i, sub); why != "" {
				return why
			}
		case sub < 0 && t.kind == dtWord && i > 0 && w.toks[i-1].kind == dtClose:
			switch {
			case t.text == "over":
				return "it uses a window function (OVER)"
			case t.text == "filter" && i+1 < len(w.toks) && w.toks[i+1].kind == dtOpen:
				return "it uses FILTER, which only an aggregate takes"
			case t.text == "within":
				return "it uses WITHIN GROUP, which only an aggregate takes"
			}
		}
	}
	return ""
}

func (w *callCheck) postgres() bool {
	return w.dialect != "mysql" && w.dialect != "mariadb" && w.dialect != "sqlite"
}

// rowAggregates are PostgreSQL's built-in aggregates that take a whole row, and so can be written x.name.
var rowAggregates = setOf("any_value", "array_agg", "count", "json_agg", "json_agg_strict", "jsonb_agg",
	"jsonb_agg_strict", "max", "min")

// attribute judges the name at toks[i], which follows a ".". In PostgreSQL's attribute notation x.f is the
// call f(x) when x has no column f, and sqlgen knows no table's columns. So a built-in aggregate written so
// is refused, unless it stands in a sub-query and x is provably that sub-query's; any other name is left to
// sqlgen-verify, which knows the user's aggregates.
func (w *callCheck) attribute(i, sub int) string {
	if i+1 < len(w.toks) && (w.toks[i+1].kind == dtOpen || isDotTok(w.toks[i+1])) {
		return "" // a function or a qualifier
	}
	k := i // the start of the qualified name
	for k >= 2 && isDotTok(w.toks[k-1]) && isNameTok(w.toks[k-2]) {
		k -= 2
	}
	if w.isTypeName(k) {
		return ""
	}
	named := k < i && !(k > 0 && isDotTok(w.toks[k-1])) // x.f, not (x).f
	foreign := ""
	if named && sub >= 0 {
		lo, hi := w.branch(i, sub)
		if from := w.fromWord(lo, hi); from < 0 {
			foreign = "has no FROM"
		} else if foreign = w.foreignColumn(k, i+1, from, hi); foreign == "" {
			return "" // a column, or an aggregate, of the sub-query's own table
		}
		foreign = "; the sub-query " + foreign
	}
	t := w.toks[i]
	name := unquoteName(t, w.dialect)
	var q strings.Builder
	for j := k; j < i-1; j++ {
		if isDotTok(w.toks[j]) {
			q.WriteString(".")
		} else {
			q.WriteString(w.toks[j].raw)
		}
	}
	switch {
	case !rowAggregates[name]:
		if c := (plan.Call{Name: name, Written: q.String() + "." + t.raw, Attribute: true}); !slices.Contains(w.calls, c) {
			w.calls = append(w.calls, c)
		}
		return ""
	case named:
		return fmt.Sprintf("it reads %[1]s.%[2]s, which PostgreSQL calls %[3]s(%[1]s) if %[1]s has no column %[3]s (write the column unqualified)%[4]s", q.String(), t.raw, name, foreign)
	}
	return fmt.Sprintf("it calls %[1]s() on what stands before .%[2]s, if that has no column %[1]s (write the column unqualified)", name, t.raw)
}

// aggregateSyntax returns what the arguments of the call at toks[open] have that only an aggregate takes.
func (w *callCheck) aggregateSyntax(open int) string {
	end := w.match[open]
	if w.word(open+1, "distinct") {
		return "DISTINCT"
	}
	if end == open+2 && w.toks[open+1].kind == dtOp && w.toks[open+1].text == "*" {
		return "*"
	}
	for i := open + 1; i < end; i++ {
		if w.toks[i].kind == dtOpen {
			i = w.match[i]
		} else if w.word(i, "order") && w.word(i+1, "by") {
			return "ORDER BY"
		}
	}
	return ""
}

// call judges one call.
func (w *callCheck) call(f sqlFunc, open, sub int) string {
	outer := ""
	if sub >= 0 {
		if outer = w.outerCall(open, sub); outer == "" {
			return "" // it belongs to its sub-query
		}
		outer = " in a sub-query that " + outer + ", so it may aggregate the statement's own rows"
	}
	// The call is the statement's own, or may be: sqlgen-verify looks it up.
	if f.isScalar(w.dialect) {
		w.record(f)
		return ""
	}
	if f.isAggregate(w.dialect) {
		return "it uses the aggregate function " + f.key + "()" + outer
	}
	if sub < 0 {
		if s := w.aggregateSyntax(open); s != "" {
			return fmt.Sprintf("it passes %s to %s(), which only an aggregate takes", s, f.key)
		}
	}
	if w.declared[f.key] {
		w.used[f.key] = true
		w.record(f)
		return ""
	}
	return fmt.Sprintf("it calls %s()%s, which sqlgen does not know to be scalar (if it is not an aggregate, say so with scalar_functions: [%s])", f.key, outer, f.key)
}

func (w *callCheck) record(f sqlFunc) {
	c := plan.Call{Schema: f.schema, Name: f.name, Written: f.key, Declared: w.declared[f.key]}
	if !slices.Contains(w.calls, c) {
		w.calls = append(w.calls, c)
	}
}

// outerCall reports why the call at toks[open], inside the sub-query opened at toks[sub], may take its columns
// from the enclosing statement (such an aggregate belongs to that statement), or "". The columns are those
// between its parentheses and those of its WITHIN GROUP (...) and FILTER (...).
func (w *callCheck) outerCall(open, sub int) string {
	lo, hi := w.branch(open, sub)
	from := w.fromWord(lo, hi)
	if from < 0 {
		return "has no FROM"
	}
	args := [][2]int{{open + 1, w.match[open]}}
	next := w.match[open] + 1
	if w.word(next, "within") && w.word(next+1, "group") && next+2 < hi && w.toks[next+2].kind == dtOpen {
		args = append(args, [2]int{next + 3, w.match[next+2]})
		next = w.match[next+2] + 1
	}
	if w.word(next, "filter") && next+1 < hi && w.toks[next+1].kind == dtOpen {
		args = append(args, [2]int{next + 2, w.match[next+1]})
	}
	for _, a := range args {
		if why := w.foreignColumn(a[0], a[1], from, hi); why != "" {
			return why
		}
	}
	return ""
}

// fromWord returns the FROM of the SELECT toks[lo:hi], -1 without one.
func (w *callCheck) fromWord(lo, hi int) int {
	for i := lo; i < hi; i++ {
		if w.toks[i].kind == dtOpen {
			i = w.match[i]
		} else if w.keyword(i, "from") && !w.word(i-1, "distinct") {
			return i
		}
	}
	return -1
}

// foreignColumn reads toks[lo:end], arguments of a call, and reports the first thing there that may be a column
// not of a table of the sub-query's FROM (toks[from], read up to toks[hi]), or "".
func (w *callCheck) foreignColumn(lo, end, from, hi int) string {
	operand := false // the previous token ends an operand
	for i := lo; i < end; i++ {
		t := w.toks[i]
		switch {
		case t.kind == dtOpen:
			if w.word(i+1, "select") || w.word(i+1, "with") {
				return "takes a sub-query as an argument"
			}
			operand = false
		case t.kind == dtComma:
			operand = false
		case t.kind == dtOp:
			operand = strings.HasSuffix(t.text, "]")
		case !isNameTok(t): // a closing parenthesis, a literal, a parameter
			operand = true
		default:
			parts := []string{t.raw} // name [. name ...] [. *]
			j := i
			for j+2 < end && isDotTok(w.toks[j+1]) && (isNameTok(w.toks[j+2]) || w.toks[j+2].text == "*") {
				j += 2
				parts = append(parts, w.toks[j].raw) // "" for *
			}
			prefix, isPrefix := argWords[t.text]
			infix, isInfix := argInfixWords[t.text]
			if w.dialect == "sqlite" && (t.text == "true" || t.text == "false") {
				isPrefix = false // a column of that name, where there is one
			}
			switch {
			case w.isTypeName(i) || w.word(i-1, "collate"):
				operand = true
			case j+1 < end && (w.toks[j+1].kind == dtOpen || len(parts) == 1 && w.isString(j+1)):
				operand = false // a function, or the type or prefix of a literal: date '...', E'...'
			case len(parts) > 1: // a column
				q := parts[:len(parts)-1]
				name := strings.Join(q, ".")
				if !w.introduces(from, hi, q) {
					return "takes a column of " + name + ", which its FROM does not name so spelled (qualify the column with a table or alias of that FROM)"
				}
				if w.outerNames(q[len(q)-1]) {
					return "takes a column of " + name + ", a name the FROM of the statement uses too (give the sub-query's table another alias)"
				}
				operand = true
			case t.kind == dtWord && t.text == "not": // keeps the state: x NOT LIKE y
			case t.kind == dtWord && isPrefix:
				operand = prefix
			case t.kind == dtWord && isInfix && operand:
				operand = infix
			case t.kind == dtWord && t.text == "by" && w.word(i-1, "order"):
				operand = false
			case t.kind == dtWord && (t.text == "first" || t.text == "last") && w.word(i-1, "nulls"):
				operand = true
			default:
				return "takes " + t.raw + ", which is not qualified by a table of its FROM (qualify the column)"
			}
			i = j
		}
	}
	return ""
}

// quoteBytes strips every quoting byte of an identifier: two spellings of one name, whatever their quotes and
// escapes ("a""b", [a"b]), are equal then.
var quoteBytes = strings.NewReplacer(`"`, "", "'", "", "`", "", "[", "", "]", "")

// outerNames reports whether name stands in the FROM clause of the statement's own SELECT, in any spelling.
func (w *callCheck) outerNames(name string) bool {
	if w.outer < 0 {
		return false
	}
	depth := 0
	for i := w.outer + 1; i < len(w.toks) && !(depth == 0 && w.keyword(i, "where")); i++ {
		switch t := w.toks[i]; {
		case t.kind == dtOpen:
			depth++
		case t.kind == dtClose:
			depth--
		case t.raw != "" && strings.EqualFold(quoteBytes.Replace(t.raw), quoteBytes.Replace(name)):
			return true
		}
	}
	return false
}

// branch returns the token range of the SELECT of the sub-query opened at toks[sub] that holds toks[at]: the
// whole of it, unless UNION, INTERSECT or EXCEPT combine several.
func (w *callCheck) branch(at, sub int) (lo, hi int) {
	lo = sub + 1
	for i := lo; i < w.match[sub]; i++ {
		switch {
		case w.toks[i].kind == dtOpen:
			i = w.match[i]
		case (w.word(i, "union") || w.word(i, "intersect") || w.word(i, "except")) && !isDotTok(w.toks[i-1]):
			if i > at {
				return lo, i
			}
			lo = i + 1
		}
	}
	return lo, w.match[sub]
}

// afterTable are the words that can follow a table of a FROM clause and are not its alias; fromEnd those that
// end the clause.
var (
	fromEnd    = setOf("where", "group", "having", "window", "order", "limit", "offset", "fetch", "for", "returning")
	afterTable = setOf("where", "group", "having", "window", "order", "limit", "offset", "fetch", "for", "returning",
		"join", "inner", "left", "right", "full", "cross", "natural", "outer", "on", "using", "straight_join",
		"use", "force", "ignore", "tablesample", "partition")
)

// introduces reports whether the FROM clause that starts at toks[from] (or the parenthesized join opened
// there), read up to toks[hi], has a table that q qualifies: its alias or, without one, its name as written or
// the name's last part (of a function, the bare name). An alias on a parenthesized join hides the tables
// inside. What it cannot read introduces nothing.
func (w *callCheck) introduces(from, hi int, q []string) bool {
	table := true // a table comes next
	for i := from + 1; i < hi; i++ {
		t := w.toks[i]
		if !table {
			switch {
			case t.kind == dtOpen:
				i = w.match[i]
			case t.kind == dtComma || w.word(i, "join") || w.word(i, "straight_join"):
				table = true
			case t.kind == dtWord && fromEnd[t.text] && !isDotTok(w.toks[i-1]):
				return false
			}
			continue
		}
		if w.word(i, "lateral") || w.word(i, "only") {
			continue
		}
		table = false
		var name []string // what the table is called
		join := -1        // the parenthesized join
		switch {
		case t.kind == dtOpen: // a sub-query or a parenthesized join
			if !w.word(i+1, "select") && !w.word(i+1, "with") && !w.word(i+1, "values") {
				join = i
			}
			i = w.match[i]
		case isNameTok(t):
			name = []string{t.raw}
			for i+2 < hi && isDotTok(w.toks[i+1]) && isNameTok(w.toks[i+2]) {
				i += 2
				name = append(name, w.toks[i].raw)
			}
			if i+1 < hi && w.toks[i+1].kind == dtOpen { // a function
				i = w.match[i+1]
				name = name[len(name)-1:]
			}
		default:
			continue
		}
		j := i + 1
		if w.word(j, "with") && w.word(j+1, "ordinality") {
			j += 2
		}
		if w.word(j, "as") {
			j++
		}
		if j < hi && isNameTok(w.toks[j]) && !(w.toks[j].kind == dtWord && afterTable[w.toks[j].text]) {
			name, join, i = []string{w.toks[j].raw}, -1, j
		}
		if len(name) > 0 && (slices.Equal(q, name) || len(q) == 1 && q[0] == name[len(name)-1]) ||
			join >= 0 && w.introduces(join, w.match[join], q) {
			return true
		}
	}
	return false
}

// checkChunking decides whether the CanBatch statement cs may be chunked (cs.Decomposable) and records what
// sqlgen-verify must look up. declared is the statement's scalar_functions: list.
func checkChunking(cs *compiledStmt, declared []string) error {
	w := &callCheck{dialect: cs.dialect, declared: map[string]bool{}, used: map[string]bool{}}
	var keys []string
	for _, s := range declared {
		f, ok := parseFuncName(s, cs.dialect)
		switch {
		case !ok:
			return fmt.Errorf("statement %s: scalar_functions: %q is not a function name (write [schema.]name, as the SQL calls it)", cs.Name, s)
		case f.isAggregate(cs.dialect):
			return fmt.Errorf("statement %s: scalar_functions: %s is a built-in aggregate function", cs.Name, f.key)
		case f.isScalar(cs.dialect):
			return fmt.Errorf("statement %s: scalar_functions: sqlgen already knows %s to be scalar; remove it", cs.Name, f.key)
		case w.declared[f.key]:
			return fmt.Errorf("statement %s: scalar_functions: %s is listed twice", cs.Name, f.key)
		}
		w.declared[f.key] = true
		keys = append(keys, f.key)
	}
	if !cs.CanBatch {
		if len(keys) > 0 {
			return fmt.Errorf("statement %s: scalar_functions has no effect: only a kind exec or many statement with exactly one collection parameter (and no sqlgen.Order, sqlgen.Seek or sqlgen.Query) is ever chunked", cs.Name)
		}
		return nil
	}
	cs.Decomposable, cs.NotDecomposableWhy = decomposable(cs)
	if cs.Decomposable && cs.StmtVerb == rt.VerbSelect {
		toks := lexDecomp(cs)
		w.toks, w.match, w.outer = toks, matchParens(toks), -1
		lo, hi, ok := w.selectList()
		var why string
		switch {
		case !ok:
			why = "its select list was not found"
		case hasExecutableComment(cs.lx, &cs.Root, cs.SelectColExprs...):
			why = "it has an executable comment (/*! */), whose SQL sqlgen does not read"
		case slices.ContainsFunc(toks[lo:min(hi+1, len(toks))], func(t dtok) bool { return t.opt }):
			why = "an optional block stands in its select list"
		case w.postgres() && hasUnicodeName(toks[lo:hi]):
			why = `it has a U&"..." identifier in its select list, which sqlgen does not decode`
		default:
			if w.word(hi, "from") {
				w.outer = hi
			}
			why = w.walk(lo, hi, -1)
		}
		if why != "" {
			cs.Decomposable, cs.NotDecomposableWhy, cs.RefusedCall = false, why, true
		} else {
			cs.ChunkCalls = w.calls
		}
	}
	if len(keys) > 0 && !cs.Decomposable {
		return fmt.Errorf("statement %s: scalar_functions does not make the statement chunkable: %s", cs.Name, cs.NotDecomposableWhy)
	}
	for _, k := range keys {
		if !w.used[k] {
			return fmt.Errorf("statement %s: scalar_functions: %s is not needed: the statement is chunked without it (only calls of the select list of a SELECT can be aggregates)", cs.Name, k)
		}
	}
	return nil
}

// hasUnicodeName reports whether toks has a PostgreSQL U&"..." identifier, which can spell any name.
func hasUnicodeName(toks []dtok) bool {
	for i := 2; i < len(toks); i++ {
		if toks[i].kind == dtName && toks[i-1].text == "&" && toks[i-2].kind == dtWord && toks[i-2].text == "u" {
			return true
		}
	}
	return false
}

// hasExecutableComment reports whether the statement has a comment that some MySQL-family server runs as SQL.
func hasExecutableComment(lx sqlLexer, blk *parsedBlock, more ...string) bool {
	for _, s := range slices.Concat(more, blk.Segments) {
		for i := 0; i < len(s); {
			end, kind, _ := lx.token(s, i)
			if lx.fam == lexMySQL && kind == tokComment && strings.HasPrefix(s[i:], "/*") && !strings.HasPrefix(s[i:], "/*+") {
				if _, ok := mysqlExecutableBody(s[i+2:]); ok {
					return true
				}
			}
			i = max(end, i+1)
		}
	}
	return slices.ContainsFunc(blk.Slots, func(sl slotRef) bool { return sl.Inner != nil && hasExecutableComment(lx, sl.Inner) })
}

// matchParens pairs the parentheses of balanced tokens (decomposable has checked them).
func matchParens(toks []dtok) []int {
	match := make([]int, len(toks))
	var open []int
	for i, t := range toks {
		switch t.kind {
		case dtOpen:
			open = append(open, i)
		case dtClose:
			o := open[len(open)-1]
			open = open[:len(open)-1]
			match[o], match[i] = i, o
		}
	}
	return match
}
