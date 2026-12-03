package sqlgen

import (
	"bytes"
	"errors"
	"fmt"
	"go/token"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// CondSpec declares a condition on the row(s) a statement returns, in the conds: key of the statement. It is
// the only place where a pipeline condition over a column is written: the generated code exposes it as a
// typed method (see emitConds), and application code never writes SQL.
type CondSpec struct {
	// Name is the exported Go identifier of the generated method, unique within the statement.
	Name string `yaml:"name"`
	// Doc is free text that becomes the Go doc comment of the generated method.
	Doc string `yaml:"doc"`
	// SQL is a boolean SQL expression evaluated by the server in the scope of the statement's output column
	// list (as if it were one more output column: the statement's tables, columns and aggregates, not its
	// output aliases, parameters or optional blocks). Its own parameters are written like any other
	// (:currency:string) and become the parameters of the generated method.
	SQL string `yaml:"sql"`
}

// compiledCond is a CondSpec after compilation: the SQL as the runtime renders it (a '?' per placeholder) and
// the method parameters in the order of the placeholders.
type compiledCond struct {
	Name   string
	Doc    string
	SQL    string     // the text with a '?' for every placeholder: a constant of the generated code
	Params []paramDef // the distinct parameters, in order of first use: the method's parameters
	Args   []int      // for each '?' of SQL, the index in Params of the value bound to it
}

// reservedCondNames are the method names of the futures and of a PipelineCond: a condition named like one
// would read, at its call site (GetAccountWhere(f).Found()), as something it is not.
var reservedCondNames = setOf("And", "Or", "Not", "Found", "NotFound", "RowsEq", "RowsGt", "RowsGe", "RowsLt",
	"RowsLe", "AssertRows", "AssertFound", "Label", "Get", "Arg", "Result")

// condProbePrefix is the SQL that wraps a condition so that the statement parser reads it as the WHERE
// clause of a statement: the parser then applies to the condition exactly the rules (quotes, comments,
// dollar quotes, :name:Type placeholders) it applies to every statement.
const condProbePrefix = "DELETE FROM cond_probe WHERE "

var undeclaredParamRE = regexp.MustCompile(`parameter :(\w+) is used before it is declared`)

// condLexMode is the lexical reading of a dialect: how comments and quoted text end.
func condLexMode(family string) sqlLexMode {
	switch family {
	case "mysql", "mariadb":
		return sqlLexMode{dashNeedsBlank: true, hashComment: true, quotes: quotesBackslash}
	}
	return sqlLexMode{quotes: quotesDoubled}
}

// compileConds compiles the conds: of a statement (see CondSpec). cs is the compiled statement the conditions
// are declared on.
func compileConds(spec StatementSpec, cs *compiledStmt, sd stmtDialect) ([]compiledCond, error) {
	if len(spec.Conds) == 0 {
		return nil, nil
	}
	fail := func(c CondSpec, format string, args ...any) error {
		return fmt.Errorf("statement %s: cond %q: %s", spec.Name, c.Name, fmt.Sprintf(format, args...))
	}
	if cs.Kind != KindOne && cs.Kind != KindMany {
		return nil, fmt.Errorf("statement %s: conds: need kind \"one\" or \"many\": a condition is decided on the rows the statement returns, and a %q statement returns none", spec.Name, cs.Kind)
	}
	if !slices.ContainsFunc(cs.Root.Slots, func(s slotRef) bool { return s.Kind == rt.SlotColPreds }) {
		return nil, fmt.Errorf("statement %s: conds: the statement has no output column list a condition column can be added to (a SELECT that is neither DISTINCT nor a UNION / INTERSECT / EXCEPT, or a RETURNING clause)", spec.Name)
	}
	stmtParams := map[string]bool{}
	for _, p := range cs.Params {
		stmtParams[strings.ToLower(p.RawName)] = true
	}
	// What a condition may not name: the output aliases (the condition is evaluated beside the select list,
	// not after it) and the columns of optional blocks (they are not in the select list when the block is off).
	forbiddenNames := map[string]string{}
	uncond := map[string]bool{}
	for _, c := range cs.UncondCols {
		uncond[strings.ToLower(c.RawName)] = true
		if expr := selectItemExpr(c.SQLExpr); expr != c.SQLExpr && !isColumnNamed(expr, c.RawName) {
			forbiddenNames[strings.ToLower(c.RawName)] = fmt.Sprintf("the output alias %q of %s: write the expression it stands for (%s)", c.RawName, c.FieldName, selectItemExpr(c.SQLExpr))
		}
	}
	for _, c := range cs.CondCols {
		k := strings.ToLower(c.RawName)
		if !uncond[k] {
			forbiddenNames[k] = fmt.Sprintf("the column %q of the optional block {?%s: ...}: a condition cannot depend on a block that may be off", c.RawName, c.CondFlag)
		}
	}

	aggregates := statementAggregates(spec, cs, sd.family)
	seenNames := map[string]bool{}
	out := make([]compiledCond, 0, len(spec.Conds))
	for _, c := range spec.Conds {
		switch {
		case c.Name == "" || !isValidGoIdent(c.Name):
			return nil, fail(c, "the name must be a Go identifier")
		case !token.IsExported(c.Name):
			first, _ := utf8.DecodeRuneInString(c.Name)
			return nil, fail(c, "the name must be an exported Go identifier (start with an upper-case letter, e.g. %q)", string(unicode.ToUpper(first))+c.Name[utf8.RuneLen(first):])
		case reservedCondNames[c.Name]:
			return nil, fail(c, "the name is used by the futures and conditions of the runtime (%s); pick one that says what the condition means", c.Name)
		case seenNames[c.Name]:
			return nil, fail(c, "the name is declared twice")
		}
		seenNames[c.Name] = true
		if r, bad := controlRune(c.Doc); bad {
			return nil, fail(c, "the doc contains a control character (U+%04X)", r)
		}

		cc, err := compileCond(spec, cs, c, sd, aggregates, stmtParams, forbiddenNames)
		if err != nil {
			return nil, err
		}
		out = append(out, cc)
	}
	return out, nil
}

func compileCond(spec StatementSpec, cs *compiledStmt, c CondSpec, sd stmtDialect, aggregates bool, stmtParams map[string]bool, forbidden map[string]string) (compiledCond, error) {
	fail := func(format string, args ...any) (compiledCond, error) {
		return compiledCond{}, fmt.Errorf("statement %s: cond %q: %s", spec.Name, c.Name, fmt.Sprintf(format, args...))
	}
	text := strings.TrimSpace(c.SQL)
	if text == "" {
		return fail("sql is empty")
	}
	if err := checkCondText(text, sd.family); err != nil {
		return fail("%v", err)
	}

	// The statement parser reads the condition as the WHERE clause of a probe statement.
	probe, err := compileStatement(0, StatementSpec{Name: spec.Name, Kind: KindExec, SQL: condProbePrefix + text}, sd)
	if err != nil {
		msg := strings.TrimPrefix(strings.TrimPrefix(err.Error(), "sqlgen: "), "statement "+spec.Name+": ")
		if m := undeclaredParamRE.FindStringSubmatch(msg); m != nil {
			name := m[1]
			if stmtParams[strings.ToLower(name)] {
				return fail("it uses :%s, a parameter of the statement; a condition cannot (it is decided on the rows the statement returned, whatever its arguments were): declare its own parameter, written like any other with its type (:%s:<type>), which becomes an argument of the generated method", name, name)
			}
			return fail("the parameter :%s has no type: write it :%s:<type> at its first use (a condition's parameters are its own)", name, name)
		}
		return fail("%s", msg)
	}
	if len(probe.Flags) > 0 {
		return fail("an optional block {?%s: ...} is not allowed in a condition", probe.Flags[0].RawName)
	}
	if probe.HasOrder || probe.HasSeek {
		return fail("sqlgen.Order / sqlgen.Seek are not allowed in a condition")
	}
	for _, p := range probe.Params {
		switch {
		case p.Kind != paramScalar:
			return fail("parameter :%s is not a plain scalar: a condition's parameters are single values (:name:int64, :name:string, ...), not slices, tuples, queries or sort directives", p.RawName)
		case p.IsArg:
			return fail("parameter :%s is declared Arg[...]: a condition's parameters are plain values, decided before the pipeline is sent", p.RawName)
		case stmtParams[strings.ToLower(p.RawName)]:
			return fail("parameter :%s has the name of a parameter of the statement, which a condition cannot use: rename the condition's parameter", p.RawName)
		}
	}
	// Flatten the probe: its SQL after the prefix, a '?' per placeholder, and the parameter of each.
	var sb strings.Builder
	var args, slotAt []int
	root := &probe.Root
	for i, seg := range root.Segments {
		sb.WriteString(seg)
		if i >= len(root.Slots) {
			continue
		}
		sl := root.Slots[i]
		switch sl.Kind {
		case rt.SlotScalar:
		case rt.SlotBranchGuardOpen, rt.SlotBranchGuardClose, rt.SlotBranchGuardWhere:
			continue // the gates of a DELETE: they write nothing in the statement's own text
		default:
			return fail("internal error: the condition parsed into a dynamic part of kind %d", sl.Kind)
		}
		slotAt = append(slotAt, sb.Len())
		sb.WriteByte('?')
		args = append(args, sl.ParamIdx)
	}
	flat, ok := strings.CutPrefix(sb.String(), condProbePrefix)
	if !ok {
		return fail("internal error: the probe statement does not start with its prefix")
	}
	lead := len(condProbePrefix) + len(flat) - len(strings.TrimLeft(flat, " \t\r\n"))
	flat = strings.TrimSpace(flat)

	// The runtime finds the placeholders of the text itself (quotes only): both readings must agree.
	for i := range slotAt {
		slotAt[i] -= lead
	}
	if !slices.Equal(slotAt, rt.PredPlaceholders(flat)) {
		return fail("the SQL has a '?' or a quote the runtime would read differently from sqlgen (a '?' outside a string literal or quoted identifier, for example a jsonb operator, which needs its function form such as jsonb_exists(); or a quote inside a comment or a backslash escape); write values as :name:type and keep quotes balanced")
	}

	// The remaining checks read the flattened text, where a parameter and its type are a '?'.
	if err := checkCondExpr(flat, sd.family); err != nil {
		return fail("%v", err)
	}
	// A condition names columns in the scope of the output list, not what the statement computed.
	for _, n := range unqualifiedNames(maskLiterals(flat, sd.family)) {
		if why, bad := forbidden[n.name]; bad {
			return fail("it names %s", why)
		}
	}
	if agg, ok := aggregateCall(flat, sd.family); ok && !aggregates {
		return fail("it uses the aggregate %s, but the statement does not aggregate: the condition's column would collapse the rows the statement returns into one. Aggregate in the statement's own select list, or write a subquery between parentheses", strings.ToUpper(agg))
	}

	cc := compiledCond{Name: c.Name, Doc: normalizeDoc(c.Doc), SQL: flat}
	idx := map[int]int{} // probe parameter index -> index in cc.Params
	for _, pi := range args {
		j, seen := idx[pi]
		if !seen {
			p := probe.Params[pi]
			j = len(cc.Params)
			idx[pi] = j
			cc.Params = append(cc.Params, p)
		}
		cc.Args = append(cc.Args, j)
	}
	return cc, nil
}

// controlRune returns the first control character of s other than a tab and a line break (a byte order mark
// counts): the generated source cannot carry one.
func controlRune(s string) (rune, bool) {
	for _, r := range s {
		if r == 0xFEFF || r < ' ' && r != '\t' && r != '\n' && r != '\r' {
			return r, true
		}
	}
	return 0, false
}

func isPostgresFamily(family string) bool { return family == "postgres" || family == "cockroachdb" }

// condQuoted returns the end of the string literal or quoted identifier that starts at s[i], or i when none
// starts there.
func condQuoted(s string, i int, family string) (int, error) {
	switch c := s[i]; {
	case c == '\'' || c == '"' || c == '`':
		m := condLexMode(family)
		// An unterminated quote also swallows whatever is appended to the text.
		if m.skip(s+" ", i) > len(s) {
			return i, errors.New("a quote is not closed")
		}
		return m.skip(s, i), nil
	case c == '[' && family == "sqlite":
		k := strings.IndexByte(s[i:], ']')
		if k < 0 {
			return i, errors.New("a [quoted] identifier is not closed")
		}
		return i + k + 1, nil
	case c == '$' && isPostgresFamily(family) && (i == 0 || !isIdentContByte(s[i-1])):
		if tag, ok := matchDollarQuoteTag(s, i); ok {
			k := strings.Index(s[i+len(tag):], tag)
			if k < 0 {
				return i, errors.New("a dollar-quoted string is not closed")
			}
			return i + 2*len(tag) + k, nil
		}
	}
	return i, nil
}

// stmtSkip returns the end of the comment, string literal or quoted identifier that starts at s[i], in the SQL
// of a statement or of a condition, or i when none starts there.
func stmtSkip(s string, i int, family string) int {
	if j, err := condQuoted(s, i, family); err == nil && j != i {
		return j
	}
	return condLexMode(family).skip(s, i)
}

// checkCondText rejects text that cannot be written as a column of the statement, whatever it means: an open
// quote or parenthesis, a comment, a semicolon, a parameter not written :name:type. It reads the text as
// written in sqlgen.yaml, before the statement parser does.
func checkCondText(s, family string) error {
	if r, bad := controlRune(s); bad {
		return fmt.Errorf("it contains a control character (U+%04X)", r)
	}
	mysql := family == "mysql" || family == "mariadb"
	parens, brackets := 0, 0
	for i := 0; i < len(s); {
		j, err := condQuoted(s, i, family)
		if err != nil {
			return err
		}
		if j != i {
			i = j
			continue
		}
		switch c := s[i]; {
		case strings.HasPrefix(s[i:], "--") || strings.HasPrefix(s[i:], "/*") || c == '#' && mysql:
			return errors.New("a comment is not allowed (it would swallow the closing of the column the condition is written as); describe the condition in its doc: text")
		case c == '$':
			if i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9' {
				return fmt.Errorf("a positional parameter reference ($%c...) is not allowed: write values as :name:type", s[i+1])
			}
			return errors.New("a '$' outside a string literal is not allowed: write values as :name:type, and quote an identifier that contains one")
		case c == '@' && family == "sqlite":
			return errors.New("an '@name' parameter is not allowed: write values as :name:type")
		case c == ';':
			return errors.New("a semicolon is not allowed: a condition is one expression")
		case c == '(':
			parens++
		case c == ')':
			if parens--; parens < 0 {
				return errors.New("a closing parenthesis has no opening one")
			}
		case c == '[':
			brackets++
		case c == ']':
			if brackets--; brackets < 0 {
				return errors.New("a closing bracket has no opening one")
			}
		}
		i++
	}
	if parens != 0 {
		return errors.New("a parenthesis is not closed")
	}
	if brackets != 0 {
		return errors.New("a bracket is not closed")
	}
	return nil
}

// condTrailing are the words and bytes after which an expression is not complete.
var condTrailing = setOf("and", "or", "not", "is", "in", "like", "ilike", "between", "xor",
	"=", "<", ">", "+", "-", "*", "/", "%", "|", "&", "^", "~", "!", ".")

// checkCondExpr rejects text that is visibly not one expression: it would change the statement the runtime
// wraps it in (CASE WHEN (<text>) THEN 1 ELSE 0 END). flat is the condition with a '?' for each parameter,
// already passed by checkCondText. The database checks the rest of the syntax, as for a statement.
func checkCondExpr(flat, family string) error {
	depth, cases, tokens := 0, 0, 0
	first, prev, last := "", "", ""
	for i := 0; i < len(flat); {
		c := flat[i]
		if isSpaceByte(c) {
			i++
			continue
		}
		tokens++
		if j, _ := condQuoted(flat, i, family); j != i {
			prev, last, i = "", "'", j
			continue
		}
		switch {
		case isIdentStartByte(c):
			j := i
			for j < len(flat) && isIdentContByte(flat[j]) {
				j++
			}
			w := strings.ToLower(flat[i:j])
			if strings.HasSuffix(strings.TrimRight(flat[:i], " \t\r\n"), ".") {
				w = "x" // a qualified name, whatever it is called
			}
			if depth == 0 {
				switch {
				case isCondTopKeyword(w, prev):
					return fmt.Errorf("%q at the top level is not part of an expression: a condition is a boolean expression (a subquery goes between parentheses, and a column with such a name is written quoted or qualified)", strings.ToUpper(w))
				case w == "case":
					cases++
				case w == "end" || w == "when" || w == "then" || w == "else":
					if cases == 0 {
						return fmt.Errorf("%q has no CASE: a condition is one boolean expression", strings.ToUpper(w))
					}
					if w == "end" {
						cases--
					}
				}
			}
			if tokens == 1 {
				first = w
			}
			prev, last, i = w, w, j
			continue
		case c >= '0' && c <= '9':
			j := i
			for j < len(flat) && (isIdentContByte(flat[j]) || flat[j] == '.') {
				j++
			}
			prev, last, i = "", "0", j
			continue
		case c == '(' || c == '[':
			depth++
		case c == ')' || c == ']':
			depth--
		case c == ',' && depth == 0:
			return errors.New("a comma at the top level makes two expressions: a condition is one boolean expression")
		}
		prev, last = "", flat[i:i+1]
		i++
	}
	switch {
	case cases != 0:
		return errors.New("a CASE has no END")
	case first == "and" || first == "or":
		return fmt.Errorf("it starts with %s: a condition is a whole boolean expression", strings.ToUpper(first))
	case condTrailing[last]:
		return fmt.Errorf("it ends with %q: the expression is not complete", strings.ToUpper(last))
	case tokens == 1 && (isNumberLiteral(flat) || isStringLiteral(flat, family)):
		return errors.New("a number or a string is not a boolean expression")
	}
	return nil
}

func isCondTopKeyword(w, prev string) bool {
	switch w {
	case "select", "union", "intersect", "except", "order", "having", "limit", "offset", "returning", "window", "values", "into", "for":
		return true
	case "group":
		return prev != "within" // percentile_cont(...) WITHIN GROUP (...)
	case "from":
		return prev != "distinct" // a IS [NOT] DISTINCT FROM b
	}
	return false
}

// maskLiterals blanks the string literals of s, keeping its identifiers, quoted ones included.
func maskLiterals(s, family string) string {
	b := []byte(s)
	for i := 0; i < len(s); {
		j, _ := condQuoted(s, i, family)
		if j == i {
			i++
			continue
		}
		if s[i] == '\'' || s[i] == '$' || s[i] == '"' && (family == "mysql" || family == "mariadb") {
			for k := i; k < j; k++ {
				b[k] = ' '
			}
		}
		i = j
	}
	return string(b)
}

var columnRefRE = regexp.MustCompile("^(?:(?:\\w+|\"[^\"]*\"|`[^`]*`|\\[[^\\]]*\\])\\s*\\.\\s*)*[\"`\\[]?(\\w+)[\"`\\]]?$")

// isColumnNamed reports whether the select item expr is a reference to a column called name: aliasing it
// with its own name leaves the name meaning the column.
func isColumnNamed(expr, name string) bool {
	m := columnRefRE.FindStringSubmatch(strings.TrimSpace(expr))
	return m != nil && strings.EqualFold(m[1], name)
}

var aggregateNames = setOf("count", "sum", "avg", "min", "max", "total", "string_agg", "array_agg", "group_concat",
	"json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "json_arrayagg", "json_objectagg",
	"json_group_array", "json_group_object", "bool_and", "bool_or", "every", "bit_and", "bit_or", "bit_xor",
	"stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp", "std", "corr", "covar_pop",
	"covar_samp", "percentile_cont", "percentile_disc")

// condClose returns the offset of the parenthesis that closes the one at s[open] (len(s) when none does) and
// whether a comma separates items directly inside it.
func condClose(s string, open int, family string) (end int, comma bool) {
	depth := 0
	for i := open; i < len(s); {
		if j := stmtSkip(s, i, family); j != i {
			i = j
			continue
		}
		switch s[i] {
		case '(', '[':
			depth++
		case ')', ']':
			if depth--; depth == 0 {
				return i, comma
			}
		case ',':
			comma = comma || depth == 1
		}
		i++
	}
	return len(s), comma
}

// skipBlank returns the offset of the first byte of s[i:] that is neither blank nor in a comment.
func skipBlank(s string, i int, family string) int {
	for i < len(s) {
		if isSpaceByte(s[i]) {
			i++
		} else if j := condLexMode(family).skip(s, i); j != i && strings.IndexByte("'\"`", s[i]) < 0 {
			i = j
		} else {
			break
		}
	}
	return i
}

// nextWord returns the lower-cased word that follows s[i:] after blanks and comments ("" when something else
// does) and the offset after it and the blanks and comments that follow.
func nextWord(s string, i int, family string) (string, int) {
	i = skipBlank(s, i, family)
	j := i
	for j < len(s) && isIdentContByte(s[j]) {
		j++
	}
	return strings.ToLower(s[i:j]), skipBlank(s, j, family)
}

// aggregateCall returns the name of an aggregate function that s calls in its own query level: not inside a
// subquery, not as a window function, and not the scalar min / max of several arguments. It knows the
// built-in aggregates only.
func aggregateCall(s, family string) (string, bool) {
	for i := 0; i < len(s); {
		if j := stmtSkip(s, i, family); j != i {
			i = j
			continue
		}
		switch c := s[i]; {
		case c == '(':
			if w, _ := nextWord(s, i+1, family); w == "select" || w == "with" {
				end, _ := condClose(s, i, family)
				i = end + 1
				continue
			}
		case isIdentStartByte(c):
			w, k := nextWord(s, i, family)
			if !aggregateNames[w] || k >= len(s) || s[k] != '(' {
				i += len(w)
				continue
			}
			end, comma := condClose(s, k, family)
			if comma && (w == "min" || w == "max") {
				break
			}
			after, n := nextWord(s, end+1, family)
			if after == "filter" && n < len(s) && s[n] == '(' {
				end, _ = condClose(s, n, family)
				after, _ = nextWord(s, end+1, family)
			}
			if after != "over" {
				return w, true
			}
			i += len(w) // a window function: its arguments and its window may still hold an aggregate
			continue
		case c >= '0' && c <= '9':
			for i < len(s) && isIdentContByte(s[i]) {
				i++
			}
			continue
		}
		i++
	}
	return "", false
}

// statementAggregates reports whether the statement returns aggregated rows: an unconditional output column
// calls an aggregate, or its own query level has GROUP BY or HAVING.
func statementAggregates(spec StatementSpec, cs *compiledStmt, family string) bool {
	for _, c := range cs.UncondCols {
		if _, ok := aggregateCall(c.SQLExpr, family); ok {
			return true
		}
	}
	depth, prev := 0, ""
	for i := 0; i < len(spec.SQL); {
		if j := stmtSkip(spec.SQL, i, family); j != i {
			i = j
			continue
		}
		switch c := spec.SQL[i]; {
		case c == '(':
			depth++
		case c == ')':
			depth--
		case isIdentStartByte(c):
			j := i
			for j < len(spec.SQL) && isIdentContByte(spec.SQL[j]) {
				j++
			}
			w := strings.ToLower(spec.SQL[i:j])
			if i > 0 && strings.IndexByte(":.?", spec.SQL[i-1]) >= 0 {
				w = "" // the name or type of a parameter or column, a flag, a qualified name
			}
			if depth == 0 && (w == "having" || w == "by" && prev == "group") {
				return true
			}
			prev, i = w, j
			continue
		}
		i++
	}
	return false
}

func isNumberLiteral(s string) bool {
	_, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return err == nil
}

// isStringLiteral reports whether s, one token, is a string: "..." is one on the MySQL family only.
func isStringLiteral(s, family string) bool {
	s = strings.TrimSpace(s)
	return s != "" && (s[0] == '\'' || s[0] == '$' || s[0] == '"' && (family == "mysql" || family == "mariadb"))
}

// condParamNames are the Go names of the parameters of a condition of statement n in its generated method:
// distinct, and none that of the statement's descriptor, desc<n>, which the method refers to.
func condParamNames(params []paramDef, n string) []string {
	used := map[string]bool{"desc" + n: true}
	names := make([]string, len(params))
	for i, p := range params {
		name := p.ParamName
		for used[name] {
			name += "Param"
		}
		used[name], names[i] = true, name
	}
	return names
}

// emitConds writes, for a statement that declares conds, the type of its conditions, the function that
// binds it to a future of the statement and one method per condition.
func emitConds(b *bytes.Buffer, cs *compiledStmt) {
	if len(cs.Conds) == 0 {
		return
	}
	n := cs.Name
	fut, rtFut, quant := "RowFuture", "rt.RowFuture", "the row the operation returned"
	if cs.Kind == KindMany {
		fut, rtFut, quant = "SliceFuture", "rt.SliceFuture", "every row the operation returned (and it returned at least one)"
	}
	row := cs.RowTypeName
	fmt.Fprintf(b, "// %sConds are the conditions that sqlgen.yaml declares on %s (the conds: key of the statement), as\n", n, n)
	fmt.Fprintf(b, "// methods of the pipeline conditions they return. Each is decided by the server, on %s,\n", quant)
	b.WriteString("// in the same round trip as the statement; NULL counts as false.\n")
	fmt.Fprintf(b, "type %sConds struct{ f *%s[%s] }\n\n", n, rtFut, row)
	fmt.Fprintf(b, "// %sWhere returns the conditions of %s for f, the future of a %s operation. A condition applied to\n", n, n, n)
	b.WriteString("// the future of another statement fails the pipeline with runtime.ErrInvalidArgument before anything is sent.\n")
	fmt.Fprintf(b, "func %sWhere(f *runtime.%s[%s]) %sConds { return %sConds{(*%s[%s])(f)} }\n\n", n, fut, row, n, n, rtFut, row)
	for _, c := range cs.Conds {
		if cs.Kind == KindMany {
			fmt.Fprintf(b, "// %s is true when the operation returned at least one row and the SQL below holds for every row\n", c.Name)
		} else {
			fmt.Fprintf(b, "// %s is true when the operation returned its row and the SQL below holds for it\n", c.Name)
		}
		b.WriteString("// (NULL counts as false); the server decides it, in the same round trip as the statement.\n")
		if c.Doc != "" {
			b.WriteString("//\n")
			for _, l := range strings.Split(c.Doc, "\n") {
				b.WriteString(strings.TrimRight("// "+l, " ") + "\n")
			}
		}
		if len(c.Args) > 0 {
			b.WriteString("//\n// SQL (each ? is bound to the arguments, in order):\n//\n")
		} else {
			b.WriteString("//\n// SQL:\n//\n")
		}
		for _, l := range strings.Split(c.SQL, "\n") {
			b.WriteString("//\t" + strings.TrimRight(l, " \t") + "\n")
		}
		names := condParamNames(c.Params, n)
		params := make([]string, len(c.Params))
		for i, p := range c.Params {
			params[i] = names[i] + " " + p.GoType
		}
		fmt.Fprintf(b, "func (fut %sConds) %s(%s) runtime.PipelineCond {\n", n, c.Name, strings.Join(params, ", "))
		fmt.Fprintf(b, "\treturn runtime.PipelineCond(fut.f.CondOf(desc%s, %s", n, strconv.Quote(c.SQL))
		for _, a := range c.Args {
			b.WriteString(", " + names[a])
		}
		b.WriteString("))\n}\n\n")
	}
}
