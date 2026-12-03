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
// An aggregate inside a sub-query of the select list belongs to the sub-query, unless its arguments (FILTER and
// WITHIN GROUP included) are columns of the enclosing statement only. That is recognised when they are
// qualified by names the sub-query's FROM gives no table (sum(t.n)) or when the sub-query has no FROM; an
// unqualified column of the enclosing statement inside a sub-query that has a FROM cannot be told from one of
// the sub-query's own.

// sqlFunc is the name of a called function.
type sqlFunc struct {
	key    string // as scalar_functions: lists it: unquoted words in lower case, quoted ones as written
	schema string // unquoted; "" when unqualified (PostgreSQL's pg_catalog counts as unqualified)
	name   string // unquoted
}

// isNameTok: a word, a quoted identifier, or a run that starts with a digit (MySQL names may; before "(" or
// "." it is not a number).
func isNameTok(t dtok) bool {
	return t.kind == dtWord || t.kind == dtName || t.kind == dtValue && t.text != ""
}

func isDotTok(t dtok) bool { return t.kind == dtOp && t.text == "." }

// unquoteName returns the identifier a name token stands for.
func unquoteName(t dtok, dialect string) string {
	s := t.text
	if t.kind == dtName && len(s) >= 2 {
		q := s[len(s)-1:]
		s = strings.ReplaceAll(s[1:len(s)-1], q+q, q)
		if dialect == "mysql" || dialect == "mariadb" || dialect == "sqlite" {
			s = strings.ToLower(s) // function names are case-insensitive there
		}
	}
	return s
}

// funcName builds the sqlFunc of the name tokens parts ([schema .] name, the dots left out).
func funcName(parts []dtok, dialect string) sqlFunc {
	texts := make([]string, len(parts))
	for i, p := range parts {
		texts[i] = p.text
	}
	f := sqlFunc{key: strings.Join(texts, "."), name: unquoteName(parts[len(parts)-1], dialect)}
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
	return f.schema == "" && sqlfunc.IsScalar(dialect, f.name)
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

// constantWords are operands that name no column.
var constantWords = setOf("true", "false", "null", "unknown", "current_date", "current_time", "current_timestamp", "localtime", "localtimestamp", "current_user", "session_user")

// callCheck walks the select list of a statement.
type callCheck struct {
	toks     []dtok
	match    []int // the matching parenthesis of every open / close token
	dialect  string
	declared map[string]bool // the keys of scalar_functions:
	used     map[string]bool // the declared keys the statement needs to be chunked
	calls    []plan.Call     // what sqlgen-verify looks up in the catalog
}

func (w *callCheck) word(i int, s string) bool {
	return i >= 0 && i < len(w.toks) && w.toks[i].kind == dtWord && w.toks[i].text == s
}

func (w *callCheck) isSyntaxWord(i int) bool {
	t := w.toks[i].text
	if syntaxWords[t] {
		return true
	}
	if (w.dialect == "mysql" || w.dialect == "mariadb") && mySyntaxWords[t] {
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
	}
	return false
}

// isTypeName reports whether the name starting at toks[i] is a type (after "::" or AS, as in CAST).
func (w *callCheck) isTypeName(i int) bool {
	if i == 0 {
		return false
	}
	if p := w.toks[i-1]; p.kind == dtOp && strings.HasSuffix(p.text, "::") || w.word(i-1, "as") {
		return true
	}
	return w.word(i, "varying") && (w.word(i-1, "character") || w.word(i-1, "char") || w.word(i-1, "bit") || w.word(i-1, "nchar"))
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
	case first > 0 && w.toks[first-1].kind == dtClose:
		return sqlFunc{}, false // an alias without AS and its column list, (...) v(a, b), or a clause: f(x) filter (
	}
	if e := w.match[open] + 1; w.word(e, "as") && (e+1 < len(w.toks) && w.toks[e+1].kind == dtOpen || w.word(e+1, "materialized") || w.word(e+1, "not") && w.word(e+2, "materialized")) {
		return sqlFunc{}, false // WITH name(columns) AS (...)
	}
	f := funcName(parts, w.dialect)
	if dotted {
		f.schema, f.key = "?", "."+f.key
	}
	return f, true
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
		if t.kind != dtWord || i > 0 && (isDotTok(w.toks[i-1]) || w.word(i-1, "as")) {
			continue
		}
		switch {
		case lo < 0:
			if t.text == "select" {
				lo = i + 1
			}
		case t.text == "where" || t.text == "from" && !w.word(i-1, "distinct"):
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

// outerCall reports why the call at toks[open], inside the sub-query opened at toks[sub], may take its
// arguments from the enclosing statement only (such an aggregate belongs to that statement), or "". The
// arguments are those between its parentheses and those of its WITHIN GROUP (...) and FILTER (...).
func (w *callCheck) outerCall(open, sub int) string {
	lo, hi := w.branch(open, sub)
	from := -1
	for i := lo; i < hi; i++ {
		if w.toks[i].kind == dtOpen {
			i = w.match[i]
		} else if w.word(i, "from") && !w.word(i-1, "distinct") {
			from = i
			break
		}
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
	foreign := ""
	for _, a := range args {
		nested := 0 // the end of the sub-query inside the arguments that is being read
		for i := a[0]; i < a[1]; i++ {
			t := w.toks[i]
			if t.kind == dtOpen && (w.word(i+1, "select") || w.word(i+1, "with")) {
				nested = max(nested, w.match[i])
			}
			if from < 0 {
				if t.kind == dtName || t.kind == dtWord && !constantWords[t.text] && !w.isSyntaxWord(i) && !w.isTypeName(i) && !(i+1 < a[1] && w.toks[i+1].kind == dtOpen) {
					return "has no FROM"
				}
				continue
			}
			// the qualifier of a column: name "." (column | "*"), not followed by another "." or "("
			if i+2 >= a[1] || !isNameTok(t) || !isDotTok(w.toks[i+1]) || w.isTypeName(i) ||
				i+3 < a[1] && (isDotTok(w.toks[i+3]) || w.toks[i+3].kind == dtOpen) {
				continue
			}
			switch {
			case !w.introduces(from, hi, t.text):
				foreign = t.text
			case i > nested:
				return "" // a column of the sub-query's own
			}
		}
	}
	if foreign != "" {
		return "does not select from " + foreign
	}
	return ""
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
// there), read up to toks[hi], qualifies columns by q: of each of its tables the alias, else the name. What it
// cannot read introduces nothing.
func (w *callCheck) introduces(from, hi int, q string) bool {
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
		name := ""
		switch {
		case t.kind == dtOpen: // a sub-query or a parenthesized join
			if !w.word(i+1, "select") && !w.word(i+1, "with") && !w.word(i+1, "values") && w.introduces(i, w.match[i], q) {
				return true
			}
			i = w.match[i]
		case isNameTok(t):
			for i+2 < hi && isDotTok(w.toks[i+1]) && isNameTok(w.toks[i+2]) {
				i += 2
			}
			name = w.toks[i].text
			if i+1 < hi && w.toks[i+1].kind == dtOpen { // a function
				i = w.match[i+1]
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
			name, i = w.toks[j].text, j
		}
		if name == q {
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
		w.toks, w.match = toks, matchParens(toks)
		lo, hi, ok := w.selectList()
		why := "its select list was not found"
		if ok {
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
