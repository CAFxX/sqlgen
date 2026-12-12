// Command testshard splits the tests of a module over CI jobs by their recorded cost.
//
//	testshard plan -dir internal/integration -durations scripts/test-durations-ENGINE.txt -shard 1/2   # a go test -run regex
//	testshard record -dir internal/integration -parallel 4 job1.log job2.log ... > scripts/test-durations-ENGINE.txt
//
// Every test of the module (Test, Fuzz and Example functions, found in its sources) falls into exactly one
// shard: the recorded ones longest first, each into the shard with the least cost so far, the others by a
// hash of their name.
//
// The cost of a test is in slot-seconds: what it takes from the shard's go test -parallel slots. A parallel test
// costs the time its (sub)tests ran, not the time it waited for a slot; a test that is not parallel runs alone,
// so it costs every slot for its whole duration. The shard that also runs the engine's other suites (sqlgen-verify,
// the wire drivers: `other-suites` in the durations) starts with their cost, so the shards finish together.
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
		flags := flag.NewFlagSet("record", flag.ContinueOnError)
		flags.SetOutput(errOut)
		dir := flags.String("dir", "internal/integration", "module whose tests are split (its packages are not the other suites)")
		parallel := flags.Int("parallel", 0, "the go test -parallel the logs were recorded with")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *parallel < 1 {
			return errors.New("record needs -parallel N, the go test -parallel of the recorded runs")
		}
		var logs []io.Reader // each one the go test -v output of one shard of one run; standard input without files
		for _, name := range flags.Args() {
			f, err := os.Open(name)
			if err != nil {
				return err
			}
			defer f.Close()
			logs = append(logs, f)
		}
		if len(logs) == 0 {
			logs = append(logs, in)
		}
		return record(logs, *dir, *parallel, out)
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

// otherSuites is the entry of the durations that is not a test: the cost of what the first shard runs besides the
// integration suite.
const otherSuites = "other-suites"

// plan splits tests into n shards.
func plan(tests []string, durations map[string]float64, n int) [][]string {
	shards, load := make([][]string, n), make([]float64, n)
	load[0] = durations[otherSuites]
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

var (
	resultLine = regexp.MustCompile(`--- (?:PASS|FAIL|SKIP): (\S+) \(([0-9.]+)s\)`)
	pauseLine  = regexp.MustCompile(`=== PAUSE\s+(\S+)`)
	packageOK  = regexp.MustCompile(`^(?:\S+Z\s+)?ok\s+(\S+)\s+([0-9.]+)s`)
)

// A shard's log has the other suites when they took at least this long; the build of the test binaries
// (`go test -exec true`, which prints an `ok` line per package in a millisecond) does not count.
const minOtherSuites = 1.0

// inModule reports whether a package of a go test log is one of the module under dir (whose tests are split).
func inModule(pkg, dir string) bool {
	return pkg == dir || strings.HasSuffix(pkg, "/"+dir) || strings.Contains(pkg, "/"+dir+"/")
}

// shardLog is what one go test -v log, of one shard of one run, says: the cost of each of its tests, and the seconds
// that its packages other than the module's took.
type shardLog struct {
	cost  map[string]float64
	other float64
}

// readRun reads a log. A test is parallel if it paused (t.Parallel). The clock of a parallel (sub)test restarts when it
// is released, so the time it waited for a slot is not in its duration; the duration of a test with subtests is the
// time it waited for them, which, with the subtests running in parallel, says nothing about its cost: only the
// subtests that have none themselves are summed (measured on CockroachDB and YugabyteDB, the duration of a
// top-level test is off by up to 10x from the time its subtests ran). The shard cannot have used more slot-seconds than
// its slots times the time go test took: if the sum is more (on an overloaded runner a test's clock runs while it is
// not scheduled), every cost is scaled down to that.
func readRun(in io.Reader, dir string, parallel int) (shardLog, error) {
	var paused = map[string]bool{}
	var seconds = map[string]float64{}
	var names []string
	var other, wall float64
	lines := bufio.NewScanner(in)
	lines.Buffer(nil, 1<<24)
	for lines.Scan() {
		line := lines.Text()
		if m := pauseLine.FindStringSubmatch(line); m != nil {
			paused[m[1]] = true
		}
		if m := packageOK.FindStringSubmatch(line); m != nil {
			s, err := strconv.ParseFloat(m[2], 64)
			if err != nil {
				return shardLog{}, fmt.Errorf("bad duration in %q", line)
			}
			if inModule(m[1], dir) {
				wall += s
			} else {
				other += s
			}
		}
		m := resultLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		s, err := strconv.ParseFloat(m[2], 64)
		if err != nil {
			return shardLog{}, fmt.Errorf("bad duration in %q", line)
		}
		if _, seen := seconds[m[1]]; !seen {
			names = append(names, m[1])
		}
		seconds[m[1]] += s
	}
	if err := lines.Err(); err != nil {
		return shardLog{}, err
	}
	hasSubtests := map[string]bool{}
	for _, name := range names {
		if parent, _, ok := cutLast(name, "/"); ok {
			hasSubtests[parent] = true
		}
	}
	cost := map[string]float64{}
	for _, name := range names {
		top, _, _ := strings.Cut(name, "/")
		switch {
		case name == top && !paused[top]:
			cost[top] += seconds[top] * float64(parallel)
		case !hasSubtests[name] && paused[top]:
			cost[top] += seconds[name]
		}
	}
	if len(cost) == 0 {
		return shardLog{}, errors.New("no test results in the input (go test -v prints them)")
	}
	var total float64
	for _, c := range cost {
		total += c
	}
	if limit := wall * float64(parallel); wall > 0 && total > limit {
		for name := range cost {
			cost[name] *= limit / total
		}
	}
	if other < minOtherSuites {
		other = 0
	}
	return shardLog{cost, other}, nil
}

func cutLast(s, sep string) (before, after string, found bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}

// record turns the output of go test -v of several runs of the shards (CI logs will do; -parallel is the one they
// ran with) into durations: the median over the runs of what each test cost, so that a slow or fast run, or a test
// that happened to run beside others, does not decide where the test goes.
func record(logs []io.Reader, dir string, parallel int, out io.Writer) error {
	costs := map[string][]float64{}
	var others []float64
	for _, in := range logs {
		r, err := readRun(in, dir, parallel)
		if err != nil {
			return err
		}
		for name, c := range r.cost {
			costs[name] = append(costs[name], c)
		}
		if r.other > 0 {
			others = append(others, r.other*float64(parallel))
		}
	}
	median := map[string]float64{}
	for name, c := range costs {
		median[name] = medianOf(c)
	}
	if len(others) > 0 {
		if _, err := fmt.Fprintf(out, "%s %.2f\n", otherSuites, medianOf(others)); err != nil {
			return err
		}
	}
	names := slices.SortedFunc(maps.Keys(median), func(a, b string) int {
		return cmp.Or(cmp.Compare(median[b], median[a]), cmp.Compare(a, b))
	})
	for _, name := range names {
		if _, err := fmt.Fprintf(out, "%s %.2f\n", name, median[name]); err != nil {
			return err
		}
	}
	return nil
}

func medianOf(xs []float64) float64 {
	xs = slices.Sorted(slices.Values(xs))
	if n := len(xs); n%2 == 0 {
		return (xs[n/2-1] + xs[n/2]) / 2
	}
	return xs[len(xs)/2]
}
