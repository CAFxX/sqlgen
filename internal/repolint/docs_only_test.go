package repolint_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const enginesWorkflow = ".github/workflows/engines.yml"

// docsOnlyPaths returns the files whose change alone lets a pull request skip engines.yml (its paths-ignore).
func docsOnlyPaths(t *testing.T) []string {
	t.Helper()
	var w struct {
		On struct {
			PullRequest struct {
				PathsIgnore []string `yaml:"paths-ignore"`
			} `yaml:"pull_request"`
		} `yaml:"on"`
	}
	if err := yaml.Unmarshal(readFile(t, enginesWorkflow), &w); err != nil {
		t.Fatalf("%s: %v", enginesWorkflow, err)
	}
	return w.On.PullRequest.PathsIgnore
}

// A pull request that changes only the files of engines.yml's paths-ignore skips every engine job, so no test or
// step of those jobs may read one: each is a markdown file, named exactly (no pattern: a new file counts as code until
// it is listed, and GitHub's filters see only the first 300 files of a diff, which then holds code anyway), that
// exists, and that neither the Go code those jobs run (every module but the root module's tests, which only ci.yml
// runs, and ci.yml runs on every pull request) nor the files their steps run mention. The scan sees string literals
// and go:embed patterns that name markdown files: a walk of a directory outside the module, or a shell command that
// names a document among other words, would get past it (none exists).
func TestDocsOnlyPathsAreReadByNoEngineJob(t *testing.T) {
	t.Parallel()
	docs := docsOnlyPaths(t)
	if len(docs) == 0 {
		t.Fatalf("%s: no paths-ignore under pull_request", enginesWorkflow)
	}
	for _, doc := range docs {
		if strings.ContainsAny(doc, "*?[]!{}") || path.Ext(doc) != ".md" || path.Clean(doc) != doc {
			t.Errorf("%s: paths-ignore %q is not the plain path of a markdown file", enginesWorkflow, doc)
		}
		if info, err := os.Stat(doc); err != nil || !info.Mode().IsRegular() {
			t.Errorf("%s: paths-ignore %q is no file of the repository: remove it", enginesWorkflow, doc)
		}
	}
	scanned := 0
	forEachGoFile(t, func(file, module string, src []byte) {
		reads, runs, err := goFileReads(file, module, src, docs)
		if err != nil {
			t.Fatal(err)
		}
		if runs {
			scanned++
		}
		for _, r := range reads {
			t.Errorf("%s, which %s lists as read by no engine job", r, enginesWorkflow)
		}
	})
	if scanned == 0 {
		t.Fatal("no Go file scanned")
	}
	steps := []string{"Makefile", "docker-compose.yml", ".github/actions/go/action.yml"}
	scripts, err := filepath.Glob("scripts/*")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range append(steps, scripts...) {
		for _, doc := range mentions(string(readFile(t, f)), docs) {
			t.Errorf("%s mentions %s, which %s lists as read by no engine job", f, doc, enginesWorkflow)
		}
	}
	for name, job := range readCI(t).Jobs {
		for _, s := range job.Steps {
			for _, doc := range mentions(s.Run, docs) {
				t.Errorf("job %s mentions %s, which %s lists as read by no engine job", name, doc, enginesWorkflow)
			}
		}
	}
}

// goFileReads returns how a Go file may read each of docs, and whether an engine job runs it at all (a test of the
// root module it does not: only ci.yml runs those).
func goFileReads(file, module string, src []byte, docs []string) (reads []string, runs bool, err error) {
	test := strings.HasSuffix(file, "_test.go")
	if module == "." && test {
		return nil, false, nil
	}
	refs, err := markdownRefs(file, src)
	if err != nil {
		return nil, true, err
	}
	for _, ref := range refs {
		for _, doc := range docs {
			if mayRead(file, module, ref, doc, test) {
				reads = append(reads, fmt.Sprintf("%s may read %s (%q)", file, doc, ref))
			}
		}
	}
	return reads, true, nil
}

// mentions returns the docs that text names.
func mentions(text string, docs []string) []string {
	var out []string
	for _, doc := range docs {
		if strings.Contains(text, doc) {
			out = append(out, doc)
		}
	}
	return out
}

// markdownRefs returns what in a Go file may name markdown files: its string literals that hold ".md" and no space
// (prose that mentions a document reads none), and the patterns of its //go:embed directives.
func markdownRefs(file string, src []byte) ([]string, error) {
	f, err := parser.ParseFile(token.NewFileSet(), file, src, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var refs []string
	add := func(s string) {
		if strings.Contains(strings.ToLower(s), ".md") && !strings.ContainsFunc(s, isSpace) {
			refs = append(refs, s)
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			s, err := strconv.Unquote(lit.Value)
			if err == nil {
				add(s)
			}
		}
		return true
	})
	for _, group := range f.Comments {
		for _, c := range group.List {
			if pattern, ok := strings.CutPrefix(c.Text, "//go:embed "); ok {
				for _, p := range strings.Fields(pattern) {
					add(strings.Trim(p, "\"`"))
				}
			}
		}
	}
	return refs, nil
}

func isSpace(r rune) bool { return r == ' ' || r == '\t' || r == '\n' }

// mayRead reports whether ref, a markdown reference in the Go file file of module, may read doc (a path from the
// repository's root). A test runs in its package's directory, so a path in a test resolves from there, or from the
// root through a helper; code that is not a test runs wherever its caller does, so only the file name counts there,
// as it does for a bare name, which the code may join to any directory. A pattern (or an extension alone, such as
// ".md") reads every markdown file in its directory or, without one, in the whole module; outside a test, in the
// whole repository.
func mayRead(file, module, ref, doc string, test bool) bool {
	dir, name := path.Dir(file), path.Base(ref)
	if strings.ContainsAny(name, "*?[%{") || strings.HasPrefix(name, ".") {
		scope := module
		switch {
		case !test:
			scope = "."
		case strings.Contains(ref, "/"):
			scope = path.Join(dir, path.Dir(ref))
			if strings.HasPrefix(doc, path.Clean(path.Dir(ref))+"/") { // from the root, through a helper
				return true
			}
		}
		return scope == "." || strings.HasPrefix(doc, scope+"/")
	}
	if !test || !strings.Contains(ref, "/") {
		return strings.EqualFold(name, path.Base(doc))
	}
	return path.Join(dir, ref) == doc || path.Clean(ref) == doc
}

func TestMayRead(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		file, module, ref, doc string
		test, want             bool
	}{
		// a path from a test's package directory
		{"internal/it/x_test.go", "internal/it", "../../README.md", "README.md", true, true},
		{"internal/it/x_test.go", "internal/it", "../../README.md", "examples/README.md", true, false},
		{"internal/it/x_test.go", "internal/it", "../../docs/SPEC.md", "docs/SPEC.md", true, true},
		// a bare name, or any name outside a test, may be joined to any directory
		{"internal/it/x_test.go", "internal/it", "README.md", "examples/README.md", true, true},
		{"wire/pgxwire/a.go", "wire/pgxwire", "../../DOCS.md", "DOCS.md", false, true},
		{"wire/pgxwire/a.go", "wire/pgxwire", "x/readme.MD", "examples/README.md", false, true},
		{"wire/pgxwire/a.go", "wire/pgxwire", "../../DOCS.md", "docs/SPEC.md", false, false},
		// an extension or a pattern reads its directory, or the whole module
		{"examples/mp/l_test.go", "examples/mp", ".md", "examples/mp/README.md", true, true},
		{"examples/mp/l_test.go", "examples/mp", ".md", "examples/README.md", true, false},
		{"examples/mp/l_test.go", "examples/mp", "../*.md", "examples/README.md", true, true},
		{"examples/mp/l_test.go", "examples/mp", "../*.md", "docs/SPEC.md", true, false},
		{"cmd/v/m.go", "cmd/v", "%s.md", "cmd/v/docs/x.md", false, true},
		{"cmd/v/m.go", "cmd/v", "%s.md", "DOCS.md", false, true},
		{"cmd/v/m.go", "cmd/v", "docs/*.md", "docs/SPEC.md", false, true},
		{"cmd/v/m_test.go", "cmd/v", "%s.md", "DOCS.md", true, false},
		{"internal/it/x_test.go", "internal/it", "docs/*.md", "docs/SPEC.md", true, true},
		{"internal/it/x_test.go", "internal/it", "docs/SPEC.md", "docs/SPEC.md", true, true},
		{"cmd/v/m_test.go", "cmd/v", "../../docs/*.md", "docs/SPEC.md", true, true},
		{"a.go", ".", "*.md", "docs/design/cross-package.md", false, true},
	} {
		if got := mayRead(c.file, c.module, c.ref, c.doc, c.test); got != c.want {
			t.Errorf("mayRead(%q, %q, %q, %q, %v) = %v, want %v", c.file, c.module, c.ref, c.doc, c.test, got, c.want)
		}
	}
}

func TestMarkdownRefs(t *testing.T) {
	t.Parallel()
	src := "package p\n\nimport _ \"embed\"\n\n//go:embed notes/*.md x.txt\nvar notes string\n\n" +
		"// DOCS.md says so.\nconst (\n\ta = \"../../README.md\"\n\tb = `.md`\n\tc = \"see DOCS.md for why\"\n" +
		"\td = \"x.go\"\n\te = \"SPEC.MD\"\n)\n"
	got, err := markdownRefs("p.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"../../README.md", ".md", "SPEC.MD", "notes/*.md"}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("markdownRefs = %q, want %q", got, want)
	}
}

// The scan flags what an engine job may read, and nothing that only ci.yml runs.
func TestDocsOnlyScan(t *testing.T) {
	t.Parallel()
	docs := []string{"DOCS.md", "docs/SPEC.md"}
	src := func(lit string) []byte { return []byte("package p\n\nconst f = " + strconv.Quote(lit) + "\n") }
	for _, c := range []struct {
		file, module, lit string
		runs              bool
		reads             int
	}{
		{"x_test.go", ".", "docs/SPEC.md", false, 0},
		{"genrt/x.go", ".", "docs/*.md", true, 2},
		{"internal/it/x_test.go", "internal/it", "../../docs/SPEC.md", true, 1},
		{"internal/it/x_test.go", "internal/it", "docs/SPEC.md", true, 1},
		{"internal/it/x_test.go", "internal/it", "../../README.md", true, 0},
		{"wire/w/x.go", "wire/w", "see DOCS.md", true, 0},
	} {
		reads, runs, err := goFileReads(c.file, c.module, src(c.lit), docs)
		if err != nil {
			t.Fatal(err)
		}
		if runs != c.runs || len(reads) != c.reads {
			t.Errorf("%s (%s) with %q: runs %v, reads %q; want %v, %d", c.file, c.module, c.lit, runs, reads, c.runs,
				c.reads)
		}
	}
	if got := mentions("cd x && go test ./... # see docs/SPEC.md", docs); !slices.Equal(got, []string{"docs/SPEC.md"}) {
		t.Errorf("mentions = %q, want docs/SPEC.md", got)
	}
}
