package repolint_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/gen"
)

// The documentation is part of the surface: every yaml block of DOCS.md and README.md must generate, every
// Go block must parse, and every `sqlgen.X` they mention must exist. A block that is deliberately not a
// whole example (an elided fragment, a rejected spelling) is preceded by an HTML comment `<!-- docs:skip -->`.

type docBlock struct {
	file, lang, body string
	line             int
}

func docBlocks(t *testing.T) []docBlock {
	t.Helper()
	var out []docBlock
	for _, f := range []string{"DOCS.md", "README.md"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n")
		for i := 0; i < len(lines); i++ {
			l := strings.TrimSpace(lines[i])
			if !strings.HasPrefix(l, "```") || len(l) == 3 {
				continue
			}
			lang, start := strings.TrimPrefix(l, "```"), i
			var body []string
			for i++; i < len(lines) && !strings.HasPrefix(strings.TrimSpace(lines[i]), "```"); i++ {
				body = append(body, lines[i])
			}
			if start > 0 && strings.Contains(lines[start-1], "docs:skip") {
				continue
			}
			out = append(out, docBlock{f, lang, strings.Join(body, "\n"), start + 1})
		}
	}
	return out
}

func TestDocsYAMLBlocksGenerate(t *testing.T) {
	t.Parallel()
	n := 0
	for _, b := range docBlocks(t) {
		if b.lang != "yaml" || !strings.Contains(b.body, "statements:") {
			continue
		}
		n++
		src := b.body
		if !strings.Contains(src, "package:") {
			src = "package: docs\n" + src
		}
		if !strings.Contains(src, "dialect:") {
			src = "dialect: postgres\n" + src
		}
		t.Run(b.file+":"+strconv.Itoa(b.line), func(t *testing.T) {
			t.Parallel()
			if _, err := gen.GenerateFromYAML([]byte(src)); err != nil {
				t.Fatalf("%v\n%s", err, b.body)
			}
		})
	}
	if n == 0 {
		t.Fatal("no yaml block found: the extraction is broken")
	}
}

// rootExports is the set of exported package-level identifiers of package sqlgen (what applications use);
// genrtExports that of package genrt (generated code and wire drivers).
func rootExports(t *testing.T) map[string]bool { return packageExports(t, ".") }

func genrtExports(t *testing.T) map[string]bool { return packageExports(t, "genrt") }

func packageExports(t *testing.T, dir string) map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	files, _ := filepath.Glob(dir + "/*.go")
	names := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.IsExported() {
					names[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.TypeSpec:
						names[s.Name.Name] = true
					case *ast.ValueSpec:
						for _, n := range s.Names {
							names[n.Name] = true
						}
					}
				}
			}
		}
	}
	return names
}

var elided = regexp.MustCompile(`\{\s*\.\.\.\s*\}`)

var rootRef = regexp.MustCompile(`\bsqlgen\.([A-Z][A-Za-z0-9_]*)`)

var genrtRef = regexp.MustCompile(`\bgenrt\.([A-Z][A-Za-z0-9_]*)`)

// directiveNames follow "sqlgen." in a configuration, naming a directive rather than a symbol of the package.
var directiveNames = map[string]bool{"Order": true, "Seek": true}

// driverSection starts the one paragraph of the user documentation that is for wire driver authors, the only
// reader of package genrt besides generated code.
const driverSection = "**Writing a driver for another engine or protocol.**"

// parseDocGo accepts what a documentation snippet is: a whole file, declarations, statements, or declarations
// followed by statements (imports are hoisted).
func parseDocGo(body string) error {
	body = elided.ReplaceAllString(body, "{}") // `if err != nil { ... }`
	if strings.HasPrefix(strings.TrimSpace(body), "package ") {
		_, err := parser.ParseFile(token.NewFileSet(), "x.go", body, parser.AllErrors)
		return err
	}
	var imports, decls, stmts []string
	lines := strings.Split(body, "\n")
	inImport, inStmts := false, false
	for _, l := range lines {
		switch {
		case inImport:
			imports = append(imports, l)
			inImport = !strings.HasPrefix(l, ")")
		case strings.HasPrefix(l, "import ("):
			imports, inImport = append(imports, l), true
		case strings.HasPrefix(l, "import "):
			imports = append(imports, l)
		case inStmts:
			stmts = append(stmts, l)
		case l == "" || strings.HasPrefix(l, " ") || strings.HasPrefix(l, "\t") || strings.HasPrefix(l, "//") ||
			strings.HasPrefix(l, "}") || strings.HasPrefix(l, ")") || strings.HasPrefix(l, "type ") ||
			strings.HasPrefix(l, "func ") || strings.HasPrefix(l, "var (") || strings.HasPrefix(l, "const ("):
			decls = append(decls, l)
		default:
			inStmts = true
			stmts = append(stmts, l)
		}
	}
	src := "package p\n" + strings.Join(imports, "\n") + "\n" + strings.Join(decls, "\n") + "\nfunc _() {\n" + strings.Join(stmts, "\n") + "\n}\n"
	_, err := parser.ParseFile(token.NewFileSet(), "x.go", src, parser.AllErrors)
	return err
}

func TestDocsGoBlocksParseAndRuntimeNamesExist(t *testing.T) {
	t.Parallel()
	exports := rootExports(t)
	n := 0
	for _, b := range docBlocks(t) {
		if b.lang != "go" {
			continue
		}
		n++
		where := b.file + ":" + strconv.Itoa(b.line)
		if err := parseDocGo(b.body); err != nil {
			t.Errorf("%s: Go block does not parse: %v", where, err)
		}
	}
	if n == 0 {
		t.Fatal("no go block found: the extraction is broken")
	}
	// Every sqlgen.X the prose or a snippet mentions, in a code span or block.
	for _, f := range []string{"DOCS.md", "README.md"} {
		raw, _ := os.ReadFile(f)
		for _, m := range rootRef.FindAllStringSubmatch(string(raw), -1) {
			// sqlgen.X is the placeholder in "everything is spelled sqlgen.X"
			if m[1] != "X" && !directiveNames[m[1]] && !exports[m[1]] {
				t.Errorf("%s mentions sqlgen.%s, which does not exist", f, m[1])
			}
		}
	}
}

// The documentation names the plumbing package genrt (generated code and wire drivers only) in the driver
// authors' paragraph and nowhere else, and only with symbols that exist.
func TestDocsNameRtOnlyForDriverAuthors(t *testing.T) {
	t.Parallel()
	rtNames := genrtExports(t)
	if !rtNames["Pipeline"] || rootExports(t)["QueueRow"] {
		t.Fatal("the genrt/sqlgen split is not what this test expects")
	}
	n := 0
	for _, f := range []string{"DOCS.md", "README.md"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, l := range strings.Split(string(raw), "\n") {
			for _, m := range genrtRef.FindAllStringSubmatch(l, -1) {
				if !strings.HasPrefix(l, driverSection) {
					t.Errorf("%s:%d names genrt.%s: package genrt is for generated code and wire drivers; only the driver authors' paragraph may name it", f, i+1, m[1])
					continue
				}
				n++
				if !rtNames[m[1]] {
					t.Errorf("%s:%d mentions genrt.%s, which does not exist", f, i+1, m[1])
				}
			}
		}
	}
	if n == 0 {
		t.Fatal("the driver authors' paragraph names no genrt symbol: the extraction is broken")
	}
}

// removedNames are spellings that no longer exist; the user documentation must not teach them.
var removedNames = regexp.MustCompile(`WithCache|NewQueriesCache|\bCache\(\)|WithMaxPartialBytes|WithPromoteThreshold|InTxOpts|params_struct|\bsqlgen\.Seq2|\bruntime\.[A-Z]|\brt\.[A-Z]|sqlgen/runtime|\bruntime/(rt|wire)\b|StatementKind|ErrNilQuery|RowsAffected(Eq|Gt|Ge|Lt|Le)|AssertRowsAffected|kind: *query|\.Into\(|BatchInto|BatchEach|\.Seek\(\)|\bq\.[A-Z]\w*Query\(|SQLGEN_FUZZ_SEEDS|sync-adapters|\w+RowCols?(All|[A-Z])|<Row>Col`)

func TestDocsDoNotMentionRemovedNames(t *testing.T) {
	t.Parallel()
	for _, f := range []string{"DOCS.md", "README.md"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, l := range strings.Split(string(raw), "\n") {
			if m := removedNames.FindString(l); m != "" {
				t.Errorf("%s:%d mentions the removed name %q", f, i+1, m)
			}
		}
	}
}

// SQL text lives only in a module's sqlgen.yaml (docs/DESIGN-PRINCIPLES.md, 5): a pipeline condition over a row
// is a generated method (`GetAccountWhere(fut).CanDebit("EUR", 5)`), never a call that takes SQL. No
// documentation file shows the removed `WhereCol(sql, args...)`, or a call of a condition or of `If` / `ElseIf` /
// `And` / `Or` that passes SQL text. SPEC.md describes the internal primitive of package genrt that the generated
// methods call: only its lines that say "primitive" may spell the name.
func docFiles(t *testing.T) []string {
	t.Helper()
	files := []string{"DOCS.md", "README.md", "SPEC.md"}
	more, err := filepath.Glob("docs/*.md")
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, more...)
	err = filepath.WalkDir("examples", func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".md") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// goFences returns the body of every ```go fence of the text, with the 1-based line the fence opens on.
func goFences(text string) (bodies []string, lines []int) {
	all := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	for i := 0; i < len(all); i++ {
		if strings.TrimSpace(all[i]) != "```go" {
			continue
		}
		start := i + 1
		var body []string
		for i++; i < len(all) && !strings.HasPrefix(strings.TrimSpace(all[i]), "```"); i++ {
			body = append(body, all[i])
		}
		bodies, lines = append(bodies, strings.Join(body, "\n")), append(lines, start)
	}
	return bodies, lines
}

var (
	goStringLit = regexp.MustCompile("\"(?:[^\"\\\\]|\\\\.)*\"|`[^`]*`")
	// A string that is SQL, not a value: an operator or placeholder, or a clause keyword.
	sqlLooking = regexp.MustCompile(`(?i)[=<>?]|\b(select|where|from|is null|is not null|like|between)\b`)
	// If, ElseIf, And and Or take a condition: a string as first argument is SQL text.
	condTaker  = regexp.MustCompile("\\.(If|ElseIf|And|Or)\\(\\s*[\"`]")
	methodCall = regexp.MustCompile(`^\s*\.\s*\w+\(`)
)

// balancedCall returns the text between the parenthesis at s[open] and its match (false when there is none).
func balancedCall(s string, open int) (string, bool) {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '"':
			for i++; i < len(s) && s[i] != '"'; i++ {
				if s[i] == '\\' {
					i++
				}
			}
		case '`':
			for i++; i < len(s) && s[i] != '`'; i++ {
			}
		case '(':
			depth++
		case ')':
			if depth--; depth == 0 {
				return s[open+1 : i], true
			}
		}
	}
	return "", false
}

func isIdentByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// sqlInConditionCalls lists the calls of a Go snippet that pass SQL text into a pipeline condition: a WhereCol
// call, a `<Stmt>Where(...)` given a string, a condition method of one (`<Stmt>Where(f).Name(...)`) given a
// string that looks like SQL, and If / ElseIf / And / Or given a string. binders counts the `<Stmt>Where(...)`
// calls it looked at.
func sqlInConditionCalls(body string) (bad []string, binders int) {
	if m := condTaker.FindString(body); m != "" {
		bad = append(bad, m)
	}
	if strings.Contains(body, "WhereCol(") {
		bad = append(bad, "WhereCol(")
	}
	for off := 0; ; {
		k := strings.Index(body[off:], "Where(")
		if k < 0 {
			break
		}
		at := off + k
		off = at + 1
		if at == 0 || !isIdentByte(body[at-1]) {
			continue // not the binder of a statement (`<Stmt>Where`)
		}
		binders++
		open := at + len("Where")
		arg, ok := balancedCall(body, open)
		if !ok {
			continue
		}
		if goStringLit.MatchString(arg) {
			bad = append(bad, "Where("+arg+")")
			continue
		}
		rest := body[open+len(arg)+2:]
		m := methodCall.FindString(rest)
		if m == "" {
			continue
		}
		args, ok := balancedCall(rest, len(m)-1)
		if !ok {
			continue
		}
		for _, lit := range goStringLit.FindAllString(args, -1) {
			if sqlLooking.MatchString(lit) {
				bad = append(bad, strings.TrimSpace(m)+args+")")
				break
			}
		}
	}
	return bad, binders
}

func TestDocsShowNoSQLTextInPipelineConditions(t *testing.T) {
	t.Parallel()
	// The detector itself: it flags each retired or SQL-taking spelling and passes the generated methods.
	for _, c := range []struct {
		src string
		bad bool
	}{
		{`p.If(fut.WhereCol("status = 'frozen'"), fn)`, true},
		{`ok := fut.WhereCol("balance >= ?", n)`, true},
		{`GetAccountWhere(fut).Covers("balance >= ?")`, true},
		{`GetAccountWhere(fut).Covers("balance_cents >= " + x)`, true},
		{`GetAccountWhere("status = 'x'")`, true},
		{"p.If(`a = 1`, fn)", true},
		{`a.And("a = 1")`, true},
		{`GetAccountWhere(fut).CanDebit("EUR", amountCents)`, false},
		{`GetAccountWhere(f).Frozen().Or(GetAccountWhere(g).Frozen())`, false},
		{`c := OrderWhere(f).Status("shipped (late)")`, false},
	} {
		if bad, _ := sqlInConditionCalls(c.src); (len(bad) > 0) != c.bad {
			t.Errorf("detector: %q flagged=%v (%v), want %v", c.src, len(bad) > 0, bad, c.bad)
		}
	}

	files, binders := docFiles(t), 0
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		for n, l := range strings.Split(text, "\n") {
			if strings.Contains(l, "WhereCol") {
				t.Errorf("%s:%d names WhereCol, which was removed: the generated condition methods replace it", f, n+1)
			}
		}
		bodies, lines := goFences(text)
		for i, body := range bodies {
			bad, n := sqlInConditionCalls(body)
			binders += n
			for _, b := range bad {
				t.Errorf("%s:%d passes SQL text to a pipeline condition: %s (declare it in the statement's conds: and call the generated method)", f, lines[i], b)
			}
		}
	}
	if len(files) < 6 || binders == 0 {
		t.Fatalf("the scan is broken: %d files, %d <Stmt>Where(...) calls found in Go blocks", len(files), binders)
	}
}

// The pipeline If takes a condition and ONE closure; further arms are chained (.ElseIf / .Else) and Taken
// takes the arm index. The documentation must not show the retired If(cond, thenFn, elseFn) or Taken().
func TestDocsShowOnlyTheChainedIf(t *testing.T) {
	t.Parallel()
	n := 0
	for _, f := range []string{"DOCS.md", "README.md", "SPEC.md"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		s := string(raw)
		if i := strings.Index(s, ".Taken()"); i >= 0 {
			t.Errorf("%s:%d shows Taken() without an arm index", f, strings.Count(s[:i], "\n")+1)
		}
		for off := 0; ; {
			k := strings.Index(s[off:], ".If(")
			if k < 0 {
				break
			}
			i := off + k + len(".If")
			off = i
			n++
			depth, commas := 0, 0
			for j := i; j < len(s); j++ {
				switch s[j] {
				case '(', '{', '[':
					depth++
				case ')', '}', ']':
					depth--
				case ',':
					if depth == 1 {
						commas++
					}
				}
				if depth == 0 {
					break
				}
			}
			if commas > 1 {
				t.Errorf("%s:%d shows If with more than a condition and one closure", f, strings.Count(s[:i], "\n")+1)
			}
		}
	}
	if n == 0 {
		t.Fatal("no .If( call found in the documentation: the scan is broken")
	}
}

// Wording that asks the reader to compensate for the implementation is a design defect report (docs/
// DESIGN-PRINCIPLES.md, 4): DOCS may carry it only inside the "Known divergences" register, whose rows the
// owner accepted.
var compensationWording = regexp.MustCompile(`(?i)keep\b[^.\n]{0,40}\bin sync|\bremember to\b|\bdo not\b[^.\n]{0,40}\bagain\b|\bexplicit cast\b|\byou must\b`)

func TestDocsCompensationWordingOnlyInTheDivergenceRegister(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("DOCS.md")
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	reg := strings.Index(s, "\n## 4. Known divergences\n")
	if reg < 0 {
		t.Fatal(`DOCS.md has no "## 4. Known divergences" section`)
	}
	end := len(s)
	if next := strings.Index(s[reg+1:], "\n## "); next >= 0 {
		end = reg + 1 + next
	}
	for _, m := range compensationWording.FindAllStringIndex(s, -1) {
		if m[0] < reg || m[0] >= end {
			t.Errorf("DOCS.md:%d says %q outside \"Known divergences\": fix the design, or record it there", strings.Count(s[:m[0]], "\n")+1, s[m[0]:m[1]])
		}
	}
}
