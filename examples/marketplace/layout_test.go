package marketplace_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

// maxColumns is what a GitHub code block shows without scrolling.
const maxColumns = 100

// Everything a reader of the example sees as code (SQL, configuration, Go, and the code blocks of
// the documents) fits a GitHub code block. Generated files are exempt.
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
			t.Errorf("%s:%d: wider than %d columns", path, l, maxColumns)
		}
		return nil
	})
	if err != nil || seen == 0 {
		t.Fatalf("walked %d files: %v", seen, err)
	}
}

// tooWide lists the lines (1-based) wider than maxColumns, a tab counting as four; in markdown only
// the lines of fenced code blocks count (prose is wrapped by the reader).
func tooWide(src string, markdown bool) []int {
	var wide []int
	code := !markdown
	for i, line := range strings.Split(src, "\n") {
		if markdown && strings.HasPrefix(strings.TrimSpace(line), "```") {
			code = !code
			continue
		}
		if code && utf8.RuneCountInString(line)+3*strings.Count(line, "\t") > maxColumns {
			wide = append(wide, i+1)
		}
	}
	return wide
}

func TestTooWide(t *testing.T) {
	t.Parallel()
	fits, long := strings.Repeat("x", maxColumns), strings.Repeat("x", maxColumns+1)
	for name, tc := range map[string]struct {
		src      string
		markdown bool
		want     []int
	}{
		"at the limit":      {src: fits},
		"over it":           {src: "a\n" + long, want: []int{2}},
		"a tab counts four": {src: "\t" + fits[3:], want: []int{1}},
		"runes, not bytes":  {src: strings.Repeat("é", maxColumns)},
		"markdown prose":    {src: long, markdown: true},
		"markdown code block": {src: long + "\n```go\n" + long + "\n```\n" + long, markdown: true,
			want: []int{3}},
	} {
		if got := tooWide(tc.src, tc.markdown); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}
