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
// the lines of fenced code blocks count (prose is wrapped by the reader). A fence of backticks or
// tildes closes at a line of at least as many of the same, and nothing else.
func tooWide(src string, markdown bool) []int {
	var wide []int
	fence := "" // the run that opened the block the line is in
	for i, line := range strings.Split(src, "\n") {
		if markdown {
			text := strings.TrimSpace(line)
			switch {
			case fence == "":
				fence = openingFence(text)
				continue
			case strings.HasPrefix(text, fence) && strings.Trim(text, fence[:1]) == "":
				fence = ""
				continue
			}
		}
		if utf8.RuneCountInString(line)+3*strings.Count(line, "\t") > maxColumns {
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
