package main

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

// Whatever the tests and the durations, every test falls into exactly one shard, the shard's regex selects
// exactly its tests, and recorded time is balanced to within the longest test (or, if longer, what the first
// shard starts with: the cost of the other suites it runs).
func TestPlanPartitionsAndBalances(t *testing.T) {
	t.Parallel()
	for seed := range uint64(300) {
		r := rand.New(rand.NewPCG(seed, 1))
		var tests []string
		durations := map[string]float64{"TestGone": 100} // recorded, since removed
		var preload float64
		if r.IntN(2) == 0 {
			preload = float64(r.IntN(3000)) / 100
			durations[otherSuites] = preload
		}
		for i := range 1 + r.IntN(60) {
			name := fmt.Sprintf("Test%d_%d", i, r.IntN(10))
			tests = append(tests, name)
			if r.IntN(4) > 0 {
				durations[name] = float64(r.IntN(2000)) / 100
			}
		}
		n := 1 + r.IntN(6)
		shards := plan(tests, durations, n)
		var all []string
		var longest float64
		load := make([]float64, n)
		load[0] = preload
		for i, shard := range shards {
			all = append(all, shard...)
			for _, s := range shard {
				load[i] += durations[s]
				longest = max(longest, durations[s])
			}
			if len(shard) == 0 {
				continue
			}
			re := regexp.MustCompile(runRegex(shard))
			for _, s := range tests {
				if re.MatchString(s) != slices.Contains(shard, s) {
					t.Fatalf("seed %d: regex of shard %d and %s", seed, i, s)
				}
			}
		}
		slices.Sort(all)
		if want := slices.Sorted(slices.Values(tests)); !slices.Equal(all, want) {
			t.Fatalf("seed %d: shards hold %v, want %v", seed, all, want)
		}
		if spread := slices.Max(load) - slices.Min(load); spread > max(longest, preload)+1e-9 {
			t.Fatalf("seed %d: loads %v differ by more than the longest test, %v, or the other suites, %v", seed, load, longest, preload)
		}
		reversed := slices.Clone(tests)
		slices.Reverse(reversed)
		for i, shard := range plan(reversed, durations, n) {
			if a, b := slices.Sorted(slices.Values(shard)), slices.Sorted(slices.Values(shards[i])); !slices.Equal(a, b) {
				t.Fatalf("seed %d: shard %d depends on the order of the tests: %v, %v", seed, i, a, b)
			}
		}
	}
}

func write(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCommand(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mod := filepath.Join(dir, "mod")
	write(t, filepath.Join(mod, "a_test.go"), `package a
func TestMain(m *testing.M) {}
func TestSlow(t *testing.T) {}
func Testify() {}
func helper() {}
func (s suite) TestMethod() {}
`)
	write(t, filepath.Join(mod, "sub", "b_test.go"), "package b\nfunc TestQuick(t *testing.T) {}\nfunc FuzzQuick(f *testing.F) {}\nfunc Example() {}\nfunc BenchmarkX(b *testing.B) {}\n")
	write(t, filepath.Join(mod, "c.go"), "package a\nfunc TestNotInATestFile() {}\n")
	durations := write(t, filepath.Join(dir, "d.txt"), "# recorded\nTestSlow 10\nTestQuick 1.5 # s\n\nFuzzQuick 1\nExample 0\n")
	broken := write(t, filepath.Join(dir, "broken", "x_test.go"), "not Go")
	empty := write(t, filepath.Join(dir, "empty", "x_test.go"), "package x\n")
	record := func(parallel int, more ...string) []string {
		return append([]string{"record", "-parallel", fmt.Sprint(parallel)}, more...)
	}
	plan := func(shard string, more ...string) []string {
		return append([]string{"plan", "-dir", mod, "-durations", durations, "-shard", shard}, more...)
	}
	for _, c := range []struct {
		name      string
		args      []string
		in        string
		out, errs string
	}{
		{name: "first shard", args: plan("1/2"), out: "^(TestSlow)$\n"},
		{name: "second shard", args: plan("2/2"), out: "^(TestQuick|FuzzQuick|Example)$\n"},
		{name: "empty shard", args: plan("5/5"), errs: "is empty"},
		{name: "shard out of range", args: plan("3/2"), errs: `bad -shard "3/2"`},
		{name: "shard zero", args: plan("0/2"), errs: "bad -shard"},
		{name: "no shard", args: []string{"plan"}, errs: "bad -shard"},
		{name: "unknown flag", args: plan("1/2", "-nope"), errs: "nope"},
		{name: "no durations", args: plan("1/2", "-durations", filepath.Join(dir, "none")), errs: "none"},
		{name: "bad line", args: plan("1/2", "-durations", write(t, filepath.Join(dir, "l"), "TestSlow\n")), errs: "bad line"},
		{name: "bad duration", args: plan("1/2", "-durations", write(t, filepath.Join(dir, "n"), "TestSlow -1\n")), errs: "bad duration"},
		{name: "unparsable module", args: plan("1/2", "-dir", filepath.Dir(broken)), errs: "x_test.go"},
		{name: "no tests", args: plan("1/2", "-dir", filepath.Dir(empty)), errs: "no tests under"},
		{name: "no such module", args: plan("1/2", "-dir", filepath.Join(dir, "none")), errs: "none"},
		{name: "record", args: record(4), in: recordedRun, out: recordedCosts},
		{name: "record without -parallel", args: []string{"record"}, in: recordedRun, errs: "record needs -parallel"},
		{name: "record from files", args: record(4, write(t, filepath.Join(dir, "r1.log"), recordedRun), write(t, filepath.Join(dir, "r2.log"), recordedRun)), out: recordedCosts},
		{name: "record a missing file", args: record(4, filepath.Join(dir, "none.log")), errs: "none.log"},
		{name: "record unknown flag", args: record(4, "-nope"), errs: "nope"},
		{name: "record nothing", args: record(4), in: "ok\n", errs: "no test results"},
		{name: "record a bad number", args: record(4), in: "--- PASS: TestA (1.2.3s)\n", errs: "bad duration"},
		{name: "record a bad package number", args: record(4), in: "--- PASS: TestA (1s)\nok  \tx/verify\t1.2.3s\n", errs: "bad duration"},
		{name: "no command", errs: "usage"},
		{name: "unknown command", args: []string{"split"}, errs: `unknown command "split"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var out, errs strings.Builder
			code := run(c.args, strings.NewReader(c.in), &out, &errs)
			if (code == 0) != (c.errs == "") || out.String() != c.out || !strings.Contains(errs.String(), c.errs) {
				t.Errorf("%v: exit %d, output %q, errors %q; want output %q, error %q", c.args, code, out.String(), errs.String(), c.out, c.errs)
			}
		})
	}
}

// One shard of a run, with go test -parallel 4: TestA is parallel and fans out into parallel lanes (the lane
// leaves ran 2 + 3.5 + 0.5 = 6 s in all, however long TestA waited for them), TestB runs alone (it kept all 4 slots
// busy, for 7.25 s), TestC is parallel and has no subtests. The packages other than the integration one took 3 s.
const recordedRun = `2026-01-01T00:00:00.1Z === RUN   TestA
2026-01-01T00:00:00.1Z === PAUSE TestA
2026-01-01T00:00:00.2Z === RUN   TestB
2026-01-01T00:00:00.2Z === RUN   TestC
2026-01-01T00:00:00.2Z === PAUSE TestC
2026-01-01T00:00:09Z --- PASS: TestA (9.00s)
2026-01-01T00:00:09Z     --- PASS: TestA/yb (8.00s)
2026-01-01T00:00:09Z         --- PASS: TestA/yb/lane0 (2.00s)
2026-01-01T00:00:09Z         --- FAIL: TestA/yb/lane1 (3.50s)
    --- SKIP: TestA/sqlite (0.50s)
--- PASS: TestB (7.25s)
    --- PASS: TestB/sub (7.00s)
--- PASS: TestC (1.50s)
2026-01-01T00:00:10Z ok  	example.com/sqlgen/internal/integration	40.000s
2026-01-01T00:00:11Z ok  	example.com/sqlgen/cmd/sqlgen-verify/verify	1.250s
2026-01-01T00:00:11Z ok  	example.com/sqlgen/wire/pgxwire	1.750s	coverage: 93.7% of statements
ok  	example.com/sqlgen/cmd/sqlgen-verify	0.001s
`

// the leaves of a parallel test, a serial test times the slots, the other suites times the slots
const recordedCosts = "other-suites 12.00\nTestB 29.00\nTestA 6.00\nTestC 1.50\n"

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestRecordReportsInputAndOutputErrors(t *testing.T) {
	t.Parallel()
	if err := record([]io.Reader{iotest.ErrReader(errors.New("torn"))}, "internal/integration", 1, failingWriter{}); err == nil || err.Error() != "torn" {
		t.Errorf("reading: %v", err)
	}
	if err := record([]io.Reader{strings.NewReader("--- PASS: TestA (1.00s)\n")}, "internal/integration", 1, failingWriter{}); err == nil || err.Error() != "disk full" {
		t.Errorf("writing: %v", err)
	}
}

// What a test costs is the median of its cost in the runs: one run that was slow (a busy runner, a test that
// ran beside the heaviest ones) or fast does not move it, and neither does the number of runs that lack the test.
func TestRecordTakesTheMedianOfTheRuns(t *testing.T) {
	t.Parallel()
	log := func(a, b float64, other string) io.Reader {
		return strings.NewReader(fmt.Sprintf("=== PAUSE TestA\n--- PASS: TestA (%.2fs)\n=== PAUSE TestB\n--- PASS: TestB (%.2fs)\n%s", a, b, other))
	}
	var out strings.Builder
	err := record([]io.Reader{
		log(1, 10, "ok  \texample.com/verify\t4.00s\n"), log(100, 20, ""), log(3, 30, "ok  \texample.com/verify\t6.00s\n"),
		log(2, 40, "ok  \texample.com/verify\t0.50s\n"), // under a second: not the shard that runs the other suites
	}, "internal/integration", 2, &out)
	if want := "other-suites 10.00\nTestB 25.00\nTestA 2.50\n"; err != nil || out.String() != want {
		t.Errorf("%q, %v, want %q", out.String(), err, want)
	}
}

// A shard cannot have used more slot-seconds than its slots times the time go test took: the costs that sum to more
// (the clock of a test runs while the runner does not schedule it) are scaled down to the limit, all alike.
func TestRecordScalesCostsToTheCapacityOfTheShard(t *testing.T) {
	t.Parallel()
	const log = `=== PAUSE TestA
--- PASS: TestA/x (60.00s)
--- PASS: TestA/y (20.00s)
=== PAUSE TestB
--- PASS: TestB (20.00s)
ok  	example.com/sqlgen/internal/integration	%s
`
	for _, c := range []struct{ name, wall, want string }{
		{"over", "5.000s", "TestA 16.00\nTestB 4.00\n"},                   // 4 slots * 5 s = 20 of 100
		{"exactly at the limit", "25.000s", "TestA 80.00\nTestB 20.00\n"}, // 4 * 25 = 100
		{"under", "26.000s", "TestA 80.00\nTestB 20.00\n"},
	} {
		var out strings.Builder
		err := record([]io.Reader{strings.NewReader(fmt.Sprintf(log, c.wall))}, "internal/integration", 4, &out)
		if err != nil || out.String() != c.want {
			t.Errorf("%s: %q, %v, want %q", c.name, out.String(), err, c.want)
		}
	}
}

// The durations that record writes are what plan reads.
func TestRecordedDurationsArePlannable(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	if err := record([]io.Reader{strings.NewReader(recordedRun)}, "internal/integration", 4, &out); err != nil {
		t.Fatal(err)
	}
	durations, err := readDurations(strings.NewReader(out.String()))
	if err != nil {
		t.Fatal(err)
	}
	// the first shard starts with the other suites (12): TestB (29) goes to the second, then TestA to the first
	// (12 + 6 < 29), then TestC to the first (18 + 1.5 < 29)
	shards := plan([]string{"TestA", "TestB", "TestC"}, durations, 2)
	if want := [][]string{{"TestA", "TestC"}, {"TestB"}}; !slices.EqualFunc(shards, want, slices.Equal) {
		t.Errorf("%v, want %v", shards, want)
	}
}
