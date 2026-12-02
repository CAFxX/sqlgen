package sqlgen

import (
	"bytes"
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
		if selectItemExpr(c.SQLExpr) != c.SQLExpr {
			forbiddenNames[strings.ToLower(c.RawName)] = fmt.Sprintf("the output alias %q of %s: write the expression it stands for (%s)", c.RawName, c.FieldName, selectItemExpr(c.SQLExpr))
		}
	}
	for _, c := range cs.CondCols {
		k := strings.ToLower(c.RawName)
		if !uncond[k] {
			forbiddenNames[k] = fmt.Sprintf("the column %q of the optional block {?%s: ...}: a condition cannot depend on a block that may be off", c.RawName, c.CondFlag)
		}
	}

	mode := condLexMode(sd.family)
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

		cc, err := compileCond(spec, cs, c, sd, mode, stmtParams, forbiddenNames)
		if err != nil {
			return nil, err
		}
		out = append(out, cc)
	}
	return out, nil
}

func compileCond(spec StatementSpec, cs *compiledStmt, c CondSpec, sd stmtDialect, mode sqlLexMode, stmtParams map[string]bool, forbidden map[string]string) (compiledCond, error) {
	fail := func(format string, args ...any) (compiledCond, error) {
		return compiledCond{}, fmt.Errorf("statement %s: cond %q: %s", spec.Name, c.Name, fmt.Sprintf(format, args...))
	}
	text := strings.TrimSpace(c.SQL)
	if text == "" {
		return fail("sql is empty")
	}
	if err := checkCondShape(text, mode); err != nil {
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
	// A condition names columns in the scope of the output list, not what the statement computed.
	for _, n := range unqualifiedNames(text) {
		if why, bad := forbidden[n.name]; bad {
			return fail("it names %s", why)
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
			return fail("the SQL needs a %s, which a condition cannot use (a condition has plain scalar parameters only)", slotKindName(sl.Kind))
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

// checkCondShape rejects text that is not one expression: it would otherwise change the statement the
// runtime wraps it in (CASE WHEN (<text>) THEN 1 ELSE 0 END). mode is the lexical reading of the dialect.
func checkCondShape(s string, mode sqlLexMode) error {
	depth := 0
	prev := ""
	words := 0
	for i := 0; i < len(s); {
		if j := mode.skip(s, i); j != i {
			if s[i] == '\'' || s[i] == '"' || s[i] == '`' {
				if j > len(s) || s[j-1] != s[i] || j-i < 2 {
					return fmt.Errorf("a quote is not closed")
				}
				prev = ""
				words++
				i = j
				continue
			}
			return fmt.Errorf("a comment is not allowed (it would swallow the closing of the column the condition is written as); describe the condition in its doc: text")
		}
		c := s[i]
		switch {
		case c == '$':
			if tag, ok := matchDollarQuoteTag(s, i); ok {
				k := strings.Index(s[i+len(tag):], tag)
				if k < 0 {
					return fmt.Errorf("a dollar-quoted string is not closed")
				}
				i += len(tag) + k + len(tag)
				prev = ""
				words++
				continue
			}
			if i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9' {
				return fmt.Errorf("a positional parameter reference ($%c...) is not allowed: write values as :name:type", s[i+1])
			}
			i++
		case c == ';':
			return fmt.Errorf("a semicolon is not allowed: a condition is one expression")
		case c == '(':
			depth++
			i++
		case c == ')':
			depth--
			if depth < 0 {
				return fmt.Errorf("a closing parenthesis has no opening one")
			}
			i++
		case isIdentStartByte(c):
			j := i
			for j < len(s) && isIdentContByte(s[j]) {
				j++
			}
			w := strings.ToLower(s[i:j])
			if depth == 0 && isCondTopKeyword(w, prev) {
				return fmt.Errorf("%q at the top level is not part of an expression: a condition is a boolean expression (a subquery goes between parentheses)", strings.ToUpper(w))
			}
			prev = w
			words++
			i = j
		case c >= '0' && c <= '9':
			j := i
			for j < len(s) && (isIdentContByte(s[j]) || s[j] == '.') {
				j++
			}
			prev = ""
			words++
			i = j
		default:
			i++
		}
	}
	if depth != 0 {
		return fmt.Errorf("a parenthesis is not closed")
	}
	if words == 1 && (isNumberLiteral(s) || isQuotedLiteral(s)) {
		return fmt.Errorf("a number or a string is not a boolean expression")
	}
	return nil
}

func isCondTopKeyword(w, prev string) bool {
	switch w {
	case "select", "union", "intersect", "except", "order", "group", "having", "limit", "offset", "returning", "window", "values", "into":
		return true
	case "from":
		return prev != "distinct" // a IS [NOT] DISTINCT FROM b
	}
	return false
}

func isNumberLiteral(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	_, err := strconv.ParseFloat(s, 64)
	return err == nil
}

func isQuotedLiteral(s string) bool {
	s = strings.TrimSpace(s)
	return len(s) >= 2 && (s[0] == '\'' || s[0] == '"') && s[len(s)-1] == s[0]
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
		params := make([]string, len(c.Params))
		for i, p := range c.Params {
			name := p.ParamName
			if name == "desc"+n {
				name += "Param"
			}
			params[i] = name + " " + p.GoType
		}
		fmt.Fprintf(b, "func (fut %sConds) %s(%s) runtime.PipelineCond {\n", n, c.Name, strings.Join(params, ", "))
		fmt.Fprintf(b, "\treturn runtime.PipelineCond(fut.f.CondOf(desc%s, %s", n, strconv.Quote(c.SQL))
		for _, a := range c.Args {
			name := c.Params[a].ParamName
			if name == "desc"+n {
				name += "Param"
			}
			b.WriteString(", " + name)
		}
		b.WriteString("))\n}\n\n")
	}
}

// slotKindName names a kind of slot for a diagnostic.
func slotKindName(k rt.SlotKind) string {
	switch k {
	case rt.SlotSlice:
		return "slice parameter"
	case rt.SlotTupleSlice:
		return "tuple-slice parameter"
	case rt.SlotQuery:
		return "composed query"
	case rt.SlotOptBlock:
		return "optional block"
	case rt.SlotSeek:
		return "keyset predicate"
	case rt.SlotOrder:
		return "sort directive"
	}
	return "dynamic part"
}
