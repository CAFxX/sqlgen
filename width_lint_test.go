package sqlgen_test

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// Lines of test files fit in maxLineWidth columns (a tab counts tabWidth). The files that predate the rule are
// listed in wideLinesBaseline with the number of their wider lines, which may only go down: a file of the list
// that gets more fails, one that gets fewer must lower its count (or leave the list at 0).
const (
	maxLineWidth      = 120
	tabWidth          = 4
	wideLinesBaseline = "testdata/wide_test_lines.txt"
)

func TestTestFilesFitTheLineWidth(t *testing.T) {
	t.Parallel()
	baseline := readWideLinesBaseline(t)
	seen := map[string]bool{}
	forEachTestFile(t, func(path, _ string, src []byte) {
		seen[path] = true
		wide := wideLines(src)
		switch allowed := baseline[path]; {
		case len(wide) > allowed:
			t.Errorf("%s: %d lines wider than %d columns (lines %v), %d allowed by %s: wrap them",
				path, len(wide), maxLineWidth, wide, allowed, wideLinesBaseline)
		case len(wide) < allowed:
			t.Errorf("%s: %d lines wider than %d columns: lower its count in %s from %d (to drop it at 0)",
				path, len(wide), maxLineWidth, wideLinesBaseline, allowed)
		}
	})
	for path := range baseline {
		if !seen[path] {
			t.Errorf("%s lists %s, which is no test file: drop it", wideLinesBaseline, path)
		}
	}
}

// wideLines returns the 1-based numbers of the lines of src wider than maxLineWidth columns.
func wideLines(src []byte) []int {
	var wide []int
	for i, line := range bytes.Split(src, []byte("\n")) {
		if lineWidth(line) > maxLineWidth {
			wide = append(wide, i+1)
		}
	}
	return wide
}

// lineWidth is the number of columns line takes: a rune each, a tab up to the next multiple of tabWidth.
func lineWidth(line []byte) int {
	w := 0
	for len(line) > 0 {
		r, n := utf8.DecodeRune(line)
		line = line[n:]
		if r == '\t' {
			w += tabWidth - w%tabWidth
			continue
		}
		w++
	}
	return w
}

// readWideLinesBaseline reads the "<count> <path>" lines of wideLinesBaseline.
func readWideLinesBaseline(t *testing.T) map[string]int {
	t.Helper()
	f, err := os.Open(wideLinesBaseline)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	baseline := map[string]int{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		count, path, ok := strings.Cut(s.Text(), " ")
		n, err := strconv.Atoi(count)
		if !ok || err != nil || n <= 0 || baseline[path] != 0 {
			t.Fatalf("%s: %q is not a line \"<count > 0> <path>\" of a path not listed before",
				wideLinesBaseline, s.Text())
		}
		baseline[path] = n
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return baseline
}

func TestLineWidth(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line string
		want int
	}{
		{"", 0},
		{"abc", 3},
		{"\tx", 5},
		{"\t\tx", 9},
		{"ab\tx", 5},
		{"abcd\tx", 9},
		{"ü€", 2},
	} {
		if got := lineWidth([]byte(tc.line)); got != tc.want {
			t.Errorf("lineWidth(%q) = %d, want %d", tc.line, got, tc.want)
		}
	}
	line := strings.Repeat("x", maxLineWidth)
	src := line + "\n" + line + "x\n\t" + line[tabWidth:] + "\n\t" + line + "\n"
	if got := wideLines([]byte(src)); fmt.Sprint(got) != "[2 4]" {
		t.Errorf("wideLines = %v, want [2 4]", got)
	}
}
