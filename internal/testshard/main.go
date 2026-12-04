// Command testshard splits the tests of a module over CI jobs by their recorded duration.
//
//	testshard plan -dir integration -durations scripts/durations.txt -shard 1/2   # a go test -run regex
//	testshard record < log-of-go-test-v > scripts/durations.txt
//
// Every test of the module (Test, Fuzz and Example functions, found in its sources) falls into exactly one
// shard: the recorded ones longest first, each into the shard with the least time so far, the others by a
// hash of their name.
package main

import (
	"bufio"
	"cmp"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"hash/fnv"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

func main() { os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

func run(args []string, in io.Reader, out, errOut io.Writer) int {
	if err := command(args, in, out, errOut); err != nil {
		fmt.Fprintln(errOut, "testshard:", err)
		return 1
	}
	return 0
}

func command(args []string, in io.Reader, out, errOut io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: testshard plan|record")
	}
	switch args[0] {
	case "record":
		return record(in, out)
	case "plan":
		flags := flag.NewFlagSet("plan", flag.ContinueOnError)
		flags.SetOutput(errOut)
		dir := flags.String("dir", ".", "module whose tests are split")
		file := flags.String("durations", "", "recorded durations (testshard record)")
		which := flags.String("shard", "", "k/n: the k-th of n shards")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		k, n, err := parseShard(*which)
		if err != nil {
			return err
		}
		tests, err := testNames(*dir)
		if err != nil {
			return err
		}
		f, err := os.Open(*file)
		if err != nil {
			return err
		}
		defer f.Close()
		durations, err := readDurations(f)
		if err != nil {
			return fmt.Errorf("%s: %w", *file, err)
		}
		shard := plan(tests, durations, n)[k-1]
		if len(shard) == 0 {
			return fmt.Errorf("shard %s of %d tests is empty", *which, len(tests))
		}
		fmt.Fprintln(out, runRegex(shard))
		return nil
	}
	return fmt.Errorf("unknown command %q", args[0])
}

func parseShard(s string) (k, n int, err error) {
	a, b, _ := strings.Cut(s, "/")
	k, errK := strconv.Atoi(a)
	n, errN := strconv.Atoi(b)
	if errK != nil || errN != nil || k < 1 || k > n {
		return 0, 0, fmt.Errorf("bad -shard %q, want k/n with 1 <= k <= n", s)
	}
	return k, n, nil
}

// testNames returns the names of the functions go test -run selects among, in every package under dir.
func testNames(dir string) ([]string, error) {
	names := map[string]bool{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			if f, ok := decl.(*ast.FuncDecl); ok && f.Recv == nil && isTest(f.Name.Name) {
				names[f.Name.Name] = true
			}
		}
		return nil
	})
	if err == nil && len(names) == 0 {
		err = fmt.Errorf("no tests under %s", dir)
	}
	return slices.Sorted(maps.Keys(names)), err
}

// isTest applies go test's naming rule: the prefix, not followed by a lower case letter.
func isTest(name string) bool {
	for _, prefix := range []string{"Test", "Fuzz", "Example"} {
		if rest, ok := strings.CutPrefix(name, prefix); ok && name != "TestMain" {
			r, _ := utf8.DecodeRuneInString(rest)
			return !unicode.IsLower(r)
		}
	}
	return false
}

// plan splits tests into n shards.
func plan(tests []string, durations map[string]float64, n int) [][]string {
	shards, load := make([][]string, n), make([]float64, n)
	var known []string
	for _, t := range tests {
		if _, ok := durations[t]; ok {
			known = append(known, t)
			continue
		}
		h := fnv.New32a()
		h.Write([]byte(t))
		i := h.Sum32() % uint32(n)
		shards[i] = append(shards[i], t)
	}
	slices.SortFunc(known, func(a, b string) int { return cmp.Or(cmp.Compare(durations[b], durations[a]), cmp.Compare(a, b)) })
	for _, t := range known {
		i := 0
		for j := range load {
			if load[j] < load[i] {
				i = j
			}
		}
		shards[i], load[i] = append(shards[i], t), load[i]+durations[t]
	}
	return shards
}

func runRegex(tests []string) string {
	quoted := make([]string, len(tests))
	for i, t := range tests {
		quoted[i] = regexp.QuoteMeta(t)
	}
	return "^(" + strings.Join(quoted, "|") + ")$"
}

// readDurations reads lines of "name seconds"; # starts a comment.
func readDurations(r io.Reader) (map[string]float64, error) {
	out := map[string]float64{}
	lines := bufio.NewScanner(r)
	for lines.Scan() {
		line, _, _ := strings.Cut(lines.Text(), "#")
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		if len(f) != 2 {
			return nil, fmt.Errorf("bad line %q", lines.Text())
		}
		s, err := strconv.ParseFloat(f[1], 64)
		if err != nil || !(s >= 0) {
			return nil, fmt.Errorf("bad duration in %q", lines.Text())
		}
		out[f[0]] = s
	}
	return out, lines.Err()
}

var resultLine = regexp.MustCompile(`--- (?:PASS|FAIL|SKIP): (\S+) \(([0-9.]+)s\)`)

// record turns the output of go test -v (a CI log will do) into durations. A top-level test weighs what its
// innermost subtests took: go test does not count the time a parallel subtest waits for its turn, while the
// time of a parent includes its children's waits.
func record(in io.Reader, out io.Writer) error {
	took := map[string]float64{}
	lines := bufio.NewScanner(in)
	lines.Buffer(nil, 1<<24)
	for lines.Scan() {
		if m := resultLine.FindStringSubmatch(lines.Text()); m != nil {
			s, err := strconv.ParseFloat(m[2], 64)
			if err != nil {
				return fmt.Errorf("bad duration in %q", lines.Text())
			}
			took[m[1]] += s
		}
	}
	if err := lines.Err(); err != nil {
		return err
	}
	if len(took) == 0 {
		return errors.New("no test results in the input (go test -v prints them)")
	}
	parents := map[string]bool{}
	for name := range took {
		for i := strings.LastIndexByte(name, '/'); i >= 0; i = strings.LastIndexByte(name[:i], '/') {
			parents[name[:i]] = true
		}
	}
	total := map[string]float64{}
	for name, s := range took {
		if !parents[name] {
			top, _, _ := strings.Cut(name, "/")
			total[top] += s
		}
	}
	names := slices.SortedFunc(maps.Keys(total), func(a, b string) int {
		return cmp.Or(cmp.Compare(total[b], total[a]), cmp.Compare(a, b))
	})
	for _, name := range names {
		if _, err := fmt.Fprintf(out, "%s %.2f\n", name, total[name]); err != nil {
			return err
		}
	}
	return nil
}
