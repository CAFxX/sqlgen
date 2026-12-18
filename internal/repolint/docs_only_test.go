package repolint_test

import (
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
// runs, and ci.yml runs on every pull request) nor the files their steps run mention.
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
		test := strings.HasSuffix(file, "_test.go")
		if module == "." && test {
			return
		}
		scanned++
		refs, err := markdownRefs(file, src)
		if err != nil {
			t.Fatal(err)
		}
		for _, ref := range refs {
			for _, doc := range docs {
				if mayRead(file, module, ref, doc, test) {
					t.Errorf("%s may read %s (%q), which %s lists as read by no engine job", file, doc, ref,
						enginesWorkflow)
				}
			}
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
		text := string(readFile(t, f))
		for _, doc := range docs {
			if strings.Contains(text, doc) {
				t.Errorf("%s mentions %s, which %s lists as read by no engine job", f, doc, enginesWorkflow)
			}
		}
	}
	for name, job := range readCI(t).Jobs {
		for _, s := range job.Steps {
			for _, doc := range docs {
				if strings.Contains(s.Run, doc) {
					t.Errorf("job %s mentions %s, which %s lists as read by no engine job", name, doc, enginesWorkflow)
				}
			}
		}
	}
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
// repository's root). A test runs in its package's directory, so a path in a test resolves from there; code that is
// not a test runs wherever its caller does, so only the file name counts there, as it does for a bare name, which the
// code may join to any directory. A pattern (or an extension alone, such as ".md") reads every markdown file in its
// directory or, without one, in the whole module.
func mayRead(file, module, ref, doc string, test bool) bool {
	dir, name := path.Dir(file), path.Base(ref)
	if strings.ContainsAny(name, "*?[%{") || strings.HasPrefix(name, ".") {
		scope := module
		if strings.Contains(ref, "/") {
			scope = path.Join(dir, path.Dir(ref))
		}
		return scope == "." || strings.HasPrefix(doc, scope+"/")
	}
	if !test || !strings.Contains(ref, "/") {
		return strings.EqualFold(name, path.Base(doc))
	}
	return path.Join(dir, ref) == doc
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
		{"cmd/v/m.go", "cmd/v", "%s.md", "DOCS.md", false, false},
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
