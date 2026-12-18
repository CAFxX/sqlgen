package repolint_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// Tests run in parallel: every top-level test of every module calls t.Parallel as a statement of its own body,
// or carries a directive that says why it cannot:
//
//	//sqlgen:serial <reason>
//
// testModules names every module of the repository, so that a walk that misses one fails.
var testModules = []string{
	".", "cmd/sqlgen-verify", "examples/marketplace", "internal/integration", "wire/mysqlwire", "wire/pgxwire",
}

const serialDirective = "//sqlgen:serial"

func TestTopLevelTestsAreParallelOrSayWhyNot(t *testing.T) {
	t.Parallel()
	checked := map[string]int{}
	fset := token.NewFileSet()
	forEachTestFile(t, func(path, module string, src []byte) {
		file, err := parser.ParseFile(fset, path, src, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		problems, n := lintParallelTests(fset, file)
		checked[module] += n
		for _, p := range problems {
			t.Error(p)
		}
	})
	for _, module := range testModules {
		if checked[module] == 0 {
			t.Errorf("module %s: no test checked", module)
		}
	}
}

// forEachTestFile calls fn, in turn, with every _test.go file of every module (testModules), its module and
// its content.
func forEachTestFile(t *testing.T, fn func(path, module string, src []byte)) {
	t.Helper()
	forEachGoFile(t, func(path, module string, src []byte) {
		if strings.HasSuffix(path, "_test.go") {
			fn(path, module, src)
		}
	})
}

// forEachGoFile calls fn, in turn, with every Go file of every module (testModules) but testdata's, its module and
// its content.
func forEachGoFile(t *testing.T, fn func(path, module string, src []byte)) {
	t.Helper()
	var walk func(dir, module string)
	walk = func(dir, module string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if dir != "." && slices.ContainsFunc(entries, func(e fs.DirEntry) bool { return e.Name() == "go.mod" }) {
			module = filepath.ToSlash(dir)
			if !slices.Contains(testModules, module) {
				t.Errorf("module %s: add it to testModules", module)
			}
		}
		for _, e := range entries {
			name, path := e.Name(), filepath.Join(dir, e.Name())
			switch {
			case strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata":
			case e.IsDir():
				walk(path, module)
			case strings.HasSuffix(name, ".go"):
				src, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				fn(filepath.ToSlash(path), module, src)
			}
		}
	}
	walk(".", ".")
}

// lintParallelTests reports the top-level tests of file that break the rule above, and how many it checked.
func lintParallelTests(fset *token.FileSet, file *ast.File) (problems []string, checked int) {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		param, ok := testParam(fn)
		if !ok {
			continue
		}
		checked++
		report := func(format string, args ...any) {
			problems = append(problems, fmt.Sprintf("%s: %s %s", fset.Position(fn.Pos()), fn.Name.Name, fmt.Sprintf(format, args...)))
		}
		reason, exempt := "", false
		if fn.Doc != nil {
			for _, c := range fn.Doc.List {
				if rest, ok := strings.CutPrefix(c.Text, serialDirective); ok {
					reason, exempt = strings.TrimSpace(rest), true
				}
			}
		}
		parallel := slices.ContainsFunc(fn.Body.List, func(s ast.Stmt) bool { return makesParallel(s, param) })
		switch {
		case exempt && reason == "":
			report("has %s without a reason", serialDirective)
		case exempt && parallel:
			report("is parallel and says it cannot be: remove %s", serialDirective)
		case !exempt && !parallel:
			report("does not call %s.Parallel(); if it cannot, say why: %s <reason>", param, serialDirective)
		}
	}
	return problems, checked
}

// testParam returns the name of the *testing.T parameter of a top-level test (as go test defines one).
func testParam(fn *ast.FuncDecl) (string, bool) {
	rest, ok := strings.CutPrefix(fn.Name.Name, "Test")
	if r, _ := utf8.DecodeRuneInString(rest); !ok || fn.Recv != nil || unicode.IsLower(r) {
		return "", false
	}
	params := fn.Type.Params.List
	if len(params) != 1 || len(params[0].Names) != 1 {
		return "", false
	}
	star, ok := params[0].Type.(*ast.StarExpr)
	if !ok {
		return "", false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "T" || !isIdent(sel.X, "testing") {
		return "", false
	}
	return params[0].Names[0].Name, true
}

// makesParallel reports whether s is t.Parallel().
func makesParallel(s ast.Stmt, t string) bool {
	expr, ok := s.(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := expr.X.(*ast.CallExpr)
	if !ok {
		return false
	}
	f, ok := call.Fun.(*ast.SelectorExpr)
	return ok && f.Sel.Name == "Parallel" && isIdent(f.X, t)
}

func isIdent(e ast.Expr, name string) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == name
}

func TestParallelLint(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, src, want string
		checked         int
	}{
		{"parallel", "func TestA(t *testing.T) { t.Parallel() }", "", 1},
		{"parallel after other statements", "func TestA(x *testing.T) { setup(); x.Parallel() }", "", 1},
		{"exempt", "// TestA counts.\n//\n//sqlgen:serial counts allocations of the process\nfunc TestA(t *testing.T) {}", "", 1},
		{"serial", "func TestA(t *testing.T) {}", "TestA does not call t.Parallel()", 1},
		{"bare name", "func Test(t *testing.T) {}", "Test does not call t.Parallel()", 1},
		{"only a subtest is parallel", `func TestA(t *testing.T) { t.Run("x", func(t *testing.T) { t.Parallel() }) }`, "does not call", 1},
		{"conditional", "func TestA(t *testing.T) { if quick { t.Parallel() } }", "does not call", 1},
		{"another receiver", "func TestA(t *testing.T) { other.Parallel() }", "does not call", 1},
		{"only a helper", "func TestA(t *testing.T) { setup(t) }", "does not call", 1},
		{"exempt without a reason", "//sqlgen:serial\nfunc TestA(t *testing.T) {}", "without a reason", 1},
		{"stale exemption", "//sqlgen:serial once needed\nfunc TestA(t *testing.T) { t.Parallel() }", "remove //sqlgen:serial", 1},
		{"not tests", "func TestMain(m *testing.M) {}\nfunc Testify(t *testing.T) {}\nfunc (s S) TestA(t *testing.T) {}\nfunc helper(t *testing.T) {}\nfunc FuzzA(f *testing.F) {}\nfunc TestB(a, b *testing.T) {}", "", 0},
		{"a benchmark", "func BenchmarkA(b *testing.B) {}", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, "x_test.go", "package x\n"+tc.src, parser.ParseComments|parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			problems, checked := lintParallelTests(fset, file)
			if checked != tc.checked {
				t.Errorf("checked %d tests, want %d", checked, tc.checked)
			}
			switch {
			case tc.want == "" && len(problems) != 0:
				t.Errorf("problems: %q", problems)
			case tc.want != "" && (len(problems) != 1 || !strings.Contains(problems[0], tc.want)):
				t.Errorf("problems = %q, want one containing %q", problems, tc.want)
			}
		})
	}
}
