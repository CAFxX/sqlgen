package repolint_test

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
	wideLinesBaseline = "internal/repolint/testdata/wide_test_lines.txt"
)

func TestTestFilesFitTheLineWidth(t *testing.T) {
	t.Parallel()
	text, err := os.ReadFile(wideLinesBaseline)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := parseWideLinesBaseline(string(text))
	if err != nil {
		t.Fatalf("%s: %v", wideLinesBaseline, err)
	}
	seen := map[string]bool{}
	forEachTestFile(t, func(path, _ string, src []byte) {
		seen[path] = true
		if why := ratchetViolation(wideLines(src), baseline[path]); why != "" {
			t.Errorf("%s: %s", path, why)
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

// ratchetViolation says what is wrong with a test file whose lines wide (numbers) are wider than maxLineWidth
// when the baseline allows it allowed such lines (0 for a file not listed): more than allowed, or fewer (the
// baseline is lowered with the file, so that it may only go down). "" when the count is exactly allowed.
func ratchetViolation(wide []int, allowed int) string {
	switch {
	case len(wide) > allowed:
		return fmt.Sprintf("%d lines wider than %d columns (lines %v), %d allowed by %s: wrap them",
			len(wide), maxLineWidth, wide, allowed, wideLinesBaseline)
	case len(wide) < allowed:
		return fmt.Sprintf("%d lines wider than %d columns: lower its count in %s from %d (to drop it at 0)",
			len(wide), maxLineWidth, wideLinesBaseline, allowed)
	}
	return ""
}

// parseWideLinesBaseline parses the "<count> <path>" lines of wideLinesBaseline: counts above 0, each path once.
func parseWideLinesBaseline(text string) (map[string]int, error) {
	baseline := map[string]int{}
	s := bufio.NewScanner(strings.NewReader(text))
	for s.Scan() {
		count, path, ok := strings.Cut(s.Text(), " ")
		n, err := strconv.Atoi(count)
		if !ok || err != nil || n <= 0 || baseline[path] != 0 {
			return nil, fmt.Errorf("%q is not a line \"<count > 0> <path>\" of a path not listed before", s.Text())
		}
		baseline[path] = n
	}
	return baseline, s.Err()
}

func TestRatchet(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		wide    []int
		allowed int
		want    string // what the verdict contains; "" for none
	}{
		{nil, 0, ""},
		{[]int{4, 9}, 2, ""},
		{[]int{4}, 0, "wrap them"},
		{[]int{4}, 1, ""},
		{[]int{4, 9}, 1, "wrap them"},
		{[]int{4, 9, 12}, 1, "wrap them"},
		{[]int{4}, 2, "lower its count"},
		{nil, 1, "lower its count"},
		{nil, 5, "lower its count"},
	} {
		got := ratchetViolation(tc.wide, tc.allowed)
		if tc.want == "" && got != "" || !strings.Contains(got, tc.want) {
			t.Errorf("ratchetViolation(%v, %d) = %q, want one containing %q", tc.wide, tc.allowed, got, tc.want)
		}
	}
}

func TestParseWideLinesBaseline(t *testing.T) {
	t.Parallel()
	got, err := parseWideLinesBaseline("3 a_test.go\n12 dir/b_test.go\n")
	if err != nil || len(got) != 2 || got["a_test.go"] != 3 || got["dir/b_test.go"] != 12 {
		t.Errorf("parsed %v, %v", got, err)
	}
	if got, err := parseWideLinesBaseline(""); err != nil || len(got) != 0 {
		t.Errorf("an empty baseline: %v, %v", got, err)
	}
	for _, bad := range []string{"0 a_test.go", "-1 a_test.go", "x a_test.go", "3", "3 a_test.go\n\n",
		"3 a_test.go\n4 a_test.go", "3 a_test.go\n3 a_test.go"} {
		if got, err := parseWideLinesBaseline(bad); err == nil {
			t.Errorf("%q parsed as %v, want an error", bad, got)
		}
	}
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
