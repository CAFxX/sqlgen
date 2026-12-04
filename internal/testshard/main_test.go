package main

import (
	"errors"
	"fmt"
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
// exactly its tests, and recorded time is balanced to within the longest test.
func TestPlanPartitionsAndBalances(t *testing.T) {
	t.Parallel()
	for seed := range uint64(300) {
		r := rand.New(rand.NewPCG(seed, 1))
		var tests []string
		durations := map[string]float64{"TestGone": 100} // recorded, since removed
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
		if spread := slices.Max(load) - slices.Min(load); spread > longest+1e-9 {
			t.Fatalf("seed %d: loads %v differ by more than the longest test, %v", seed, load, longest)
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
		{name: "record", args: []string{"record"}, in: `2026-01-01T00:00:00Z --- PASS: TestA (9.00s)
2026-01-01T00:00:00Z     --- PASS: TestA/yb (8.00s)
2026-01-01T00:00:00Z         --- PASS: TestA/yb/lane0 (2.00s)
2026-01-01T00:00:00Z         --- FAIL: TestA/yb/lane1 (3.50s)
    --- SKIP: TestA/sqlite (0.00s)
=== RUN TestB
--- PASS: TestB (7.25s)
`, out: "TestB 7.25\nTestA 5.50\n"},
		{name: "record nothing", args: []string{"record"}, in: "ok\n", errs: "no test results"},
		{name: "record a bad number", args: []string{"record"}, in: "--- PASS: TestA (1.2.3s)\n", errs: "bad duration"},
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

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestRecordReportsInputAndOutputErrors(t *testing.T) {
	t.Parallel()
	if err := record(iotest.ErrReader(errors.New("torn")), failingWriter{}); err == nil || err.Error() != "torn" {
		t.Errorf("reading: %v", err)
	}
	if err := record(strings.NewReader("--- PASS: TestA (1.00s)\n"), failingWriter{}); err == nil || err.Error() != "disk full" {
		t.Errorf("writing: %v", err)
	}
}
