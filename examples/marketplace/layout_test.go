package marketplace_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

const (
	// maxColumns is what a GitHub code block shows without scrolling.
	maxColumns = 100
	// maxProseColumns is the width the prose of the documents is wrapped at (a reader's editor
	// shows it whole; a table row cannot be wrapped and is exempt).
	maxProseColumns = 120
)

// Everything a reader of the example sees as code (SQL, configuration, Go, and the code blocks of
// the documents) fits a GitHub code block, and the prose of the documents is wrapped. Generated
// files are exempt.
func TestCodeFitsAGitHubCodeBlock(t *testing.T) {
	t.Parallel()
	seen := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		ext := filepath.Ext(path)
		switch {
		case err != nil || d.IsDir() || strings.HasSuffix(path, "_gen.go"):
			return err
		case ext != ".go" && ext != ".sql" && ext != ".yaml" && ext != ".md":
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		seen++
		for _, l := range tooWide(string(src), ext == ".md") {
			t.Errorf("%s:%d: too wide", path, l)
		}
		return nil
	})
	if err != nil || seen == 0 {
		t.Fatalf("walked %d files: %v", seen, err)
	}
}

// tooWide lists the lines (1-based) wider than maxColumns, a tab counting as four; in markdown that
// is the lines of fenced code blocks, and the prose outside them may have maxProseColumns (a table
// row any width). A fence of backticks or tildes closes at a line of at least as many of the same,
// and nothing else.
func tooWide(src string, markdown bool) []int {
	var wide []int
	fence := "" // the run that opened the block the line is in
	for i, line := range strings.Split(src, "\n") {
		limit := maxColumns
		if markdown {
			text := strings.TrimSpace(line)
			switch {
			case fence == "":
				if fence = openingFence(text); fence != "" || strings.HasPrefix(text, "|") {
					continue
				}
				limit = maxProseColumns
			case strings.HasPrefix(text, fence) && strings.Trim(text, fence[:1]) == "":
				fence = ""
				continue
			}
		}
		if utf8.RuneCountInString(line)+3*strings.Count(line, "\t") > limit {
			wide = append(wide, i+1)
		}
	}
	return wide
}

// openingFence returns the run of backticks or tildes that makes text open a code block, or "".
func openingFence(text string) string {
	for _, mark := range []string{"`", "~"} {
		if n := len(text) - len(strings.TrimLeft(text, mark)); n >= 3 {
			return text[:n]
		}
	}
	return ""
}

func TestTooWide(t *testing.T) {
	t.Parallel()
	fits, long := strings.Repeat("x", maxColumns), strings.Repeat("x", maxColumns+1)
	prose, longProse := strings.Repeat("x", maxProseColumns), strings.Repeat("x", maxProseColumns+1)
	for name, tc := range map[string]struct {
		src      string
		markdown bool
		want     []int
	}{
		"at the limit":      {src: fits},
		"over it":           {src: "a\n" + long, want: []int{2}},
		"a tab counts four": {src: "\t" + fits[3:], want: []int{1}},
		"runes, not bytes":  {src: strings.Repeat("é", maxColumns)},
		"markdown prose":    {src: long + "\n" + prose, markdown: true},
		"long prose":        {src: "a\n" + longProse, markdown: true, want: []int{2}},
		"a table row":       {src: "| " + longProse + " |", markdown: true},
		"markdown code block": {src: long + "\n```go\n" + long + "\n```\n" + long, markdown: true,
			want: []int{3}},
		"a shorter fence inside": {src: "````\n```\n" + long + "\n````\n" + long, markdown: true,
			want: []int{3}},
		"tildes": {src: "~~~ sql\n```\n" + long + "\n~~~\n" + long, markdown: true,
			want: []int{3}},
	} {
		if got := tooWide(tc.src, tc.markdown); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// A marketplace appears one way, app.ProvisionMarketplace, which writes its terms with it: nothing
// else, tests included, asks the tenants module for its control plane.
func TestOnlyTheApplicationProvisionsMarketplaces(t *testing.T) {
	t.Parallel()
	var callers []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".go" {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if s, ok := n.(*ast.SelectorExpr); ok && s.Sel.Name == "Provision" {
				if x, ok := s.X.(*ast.Ident); ok && x.Name == "tenants" {
					callers = append(callers, filepath.ToSlash(path))
				}
			}
			return true
		})
		return nil
	})
	if want := []string{"internal/app/app.go"}; err != nil || !slices.Equal(callers, want) {
		t.Fatalf("tenants.Provision is used in %v (%v), want %v", callers, err, want)
	}
}
