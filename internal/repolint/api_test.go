package repolint_test

import (
	"go/ast"
	"go/build"
	"go/doc"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// apiDir holds one file per public package: its exported declarations, without comments. A change of the
// public API shows up in the diff of these files; `make api` rewrites them.
const apiDir = "internal/repolint/testdata/api"

// publicPackages lists the directories of the packages other modules can import: every library package
// outside internal/ and the examples, in this module and in the nested ones.
func publicPackages(t *testing.T) []string {
	t.Helper()
	var dirs []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		switch name := d.Name(); {
		case path == ".":
		case strings.HasPrefix(name, "."), name == "internal", name == "examples", name == "testdata":
			return filepath.SkipDir
		}
		pkg, err := build.ImportDir(path, 0)
		if _, none := err.(*build.NoGoError); none {
			return nil
		}
		if err != nil {
			return err
		}
		if pkg.Name != "main" && len(pkg.GoFiles) > 0 {
			dirs = append(dirs, filepath.ToSlash(path))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return dirs
}

// exportedAPI renders the exported declarations of the package in dir as `go doc -all` selects them, without
// comments, sorted so that moving a declaration between files changes nothing.
func exportedAPI(t *testing.T, dir string) string {
	t.Helper()
	pkg, err := build.ImportDir(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, name := range pkg.GoFiles {
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	p, err := doc.NewFromFiles(fset, files, "example.com/"+pkg.Name)
	if err != nil {
		t.Fatal(err)
	}
	values, funcs := slices.Concat(p.Consts, p.Vars), p.Funcs
	var decls []string
	render := func(decl ast.Node) {
		ast.Inspect(decl, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.Field:
				n.Doc, n.Comment = nil, nil
			case *ast.ValueSpec:
				n.Doc, n.Comment = nil, nil
			case *ast.TypeSpec:
				n.Doc, n.Comment = nil, nil
			case *ast.GenDecl:
				n.Doc = nil
			case *ast.FuncDecl:
				n.Doc, n.Body = nil, nil
			case *ast.StructType:
				n.Incomplete = false // no note about unexported fields: they are not API
			}
			return true
		})
		var b strings.Builder
		// A file set without positions: the layout of the source does not reach the snapshot.
		if err := printer.Fprint(&b, token.NewFileSet(), decl); err != nil {
			t.Fatal(err)
		}
		decls = append(decls, b.String())
	}
	for _, typ := range p.Types {
		render(typ.Decl)
		values = slices.Concat(values, typ.Consts, typ.Vars)
		funcs = slices.Concat(funcs, typ.Funcs, typ.Methods)
	}
	for _, v := range values {
		render(v.Decl)
	}
	for _, f := range funcs {
		render(f.Decl)
	}
	slices.Sort(decls)
	return "package " + pkg.Name + "\n\n" + strings.Join(decls, "\n") + "\n"
}

// lineDifference returns the lines of a that b does not have, counting repetitions.
func lineDifference(a, b string) []string {
	have := map[string]int{}
	for _, l := range strings.Split(b, "\n") {
		have[l]++
	}
	var out []string
	for _, l := range strings.Split(a, "\n") {
		if have[l] > 0 {
			have[l]--
			continue
		}
		out = append(out, l)
	}
	return out
}

// The exported API of every public package is the one checked in under apiDir.
func TestPublicAPI(t *testing.T) {
	t.Parallel()
	update := os.Getenv("SQLGEN_UPDATE_API") != ""
	want := map[string]bool{}
	dirs := publicPackages(t)
	if !slices.Contains(dirs, ".") || !slices.Contains(dirs, "genrt") {
		t.Fatalf("public packages %v: the walk misses the module root or genrt", dirs)
	}
	for _, dir := range dirs {
		name := "sqlgen.txt"
		if dir != "." {
			name = strings.ReplaceAll(dir, "/", "_") + ".txt"
		}
		want[name] = true
		file := filepath.Join(apiDir, name)
		got := exportedAPI(t, dir)
		if update {
			if err := os.WriteFile(file, []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		old, err := os.ReadFile(file)
		if err != nil {
			t.Errorf("public package %s has no API snapshot; run `make api`: %v", dir, err)
			continue
		}
		if string(old) != got {
			t.Errorf("the exported API of %s differs from %s; if that is intended, run `make api`\ngone:\n%s\nnew:\n%s",
				dir, file, strings.Join(lineDifference(string(old), got), "\n"),
				strings.Join(lineDifference(got, string(old)), "\n"))
		}
	}
	entries, err := os.ReadDir(apiDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		switch {
		case want[e.Name()]:
		case update:
			if err := os.Remove(filepath.Join(apiDir, e.Name())); err != nil {
				t.Fatal(err)
			}
		default:
			t.Errorf("%s/%s is the snapshot of no public package; run `make api`", apiDir, e.Name())
		}
	}
}

// The snapshot holds what a user of a package can refer to and nothing else.
func TestPublicAPIRendering(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const src = `// Package p is a package.
package p

type hidden struct{}

// Promoted is reached through T.
func (hidden) Promoted() {}

// T is a type.
type T struct {
	hidden
	A int // a
	b int
}

type Kind int

const (
	kindNone Kind = iota
	KindA
)

var V, w = 1, 2

func (t *T) M(x int) error { return nil }

func (t *T) m() {}

func F() T { return T{} }

func f() {}
`
	if err := os.WriteFile(filepath.Join(dir, "p.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	got := exportedAPI(t, dir)
	for _, want := range []string{
		"A int", "func (t *T) M(x int) error", "func F() T", "type Kind int", "KindA Kind", "V, _ = 1, 2",
		"Promoted()",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	for _, not := range []string{"b int", "kindNone", "func (t *T) m()", "func f()", "//", "return", "is a type"} {
		if strings.Contains(got, not) {
			t.Errorf("%q should not be in\n%s", not, got)
		}
	}
}
