package repolint_test

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

const budgetsFile = "scripts/ci-budgets.txt"

func readBudgets(t *testing.T) map[string]int {
	t.Helper()
	raw, err := os.ReadFile(budgetsFile)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for line := range strings.Lines(string(raw)) {
		line, _, _ = strings.Cut(line, "#")
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		n, err := strconv.Atoi(f[len(f)-1])
		if _, twice := out[f[0]]; len(f) != 2 || err != nil || n <= 0 || twice {
			t.Fatalf("%s: bad or repeated line %q", budgetsFile, line)
		}
		out[f[0]] = n
	}
	return out
}

type ciWorkflow struct {
	Jobs map[string]ciJob
}

type ciJob struct {
	Strategy struct {
		Matrix struct {
			Engine  []string
			Suite   []string
			Include []struct {
				Engine, Shard   string
				IntegrationOnly bool `yaml:"integration_only"`
			}
		}
	}
	Steps []ciStep
}

type ciStep struct{ Name, ID, Run, Uses, If string }

// ciWorkflows are the workflows that run on every push: the hermetic suites and the engines'.
var ciWorkflows = []string{".github/workflows/ci.yml", ".github/workflows/engines.yml"}

// readCI returns the jobs of every workflow of ciWorkflows, as one workflow.
func readCI(t *testing.T) ciWorkflow {
	t.Helper()
	all := ciWorkflow{Jobs: map[string]ciJob{}}
	for _, file := range ciWorkflows {
		var w ciWorkflow
		if err := yaml.Unmarshal(readFile(t, file), &w); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		for name, job := range w.Jobs {
			if _, twice := all.Jobs[name]; twice {
				t.Fatalf("%s: job %s is also a job of another workflow", file, name)
			}
			all.Jobs[name] = job
		}
	}
	return all
}

func readFile(t *testing.T, file string) []byte {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// engines returns the engines of a job's matrix, in either of its lists.
func (j ciJob) engines() []string {
	out := slices.Clone(j.Strategy.Matrix.Engine)
	for _, in := range j.Strategy.Matrix.Include {
		out = append(out, in.Engine)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Every engine of the compose stack runs in the engines job, once, except PostgreSQL 18, which has jobs of its own
// (engines-postgres18, one per group of suites). A job may run a pair of engines (a comma separated list: they share
// the runner, the Go setup and the test compile) but not a sharded engine, which takes runners of its own. One split
// into shards runs every shard, each once, and its other suites in exactly one of them.
func TestEveryEngineRunsEveryShard(t *testing.T) {
	t.Parallel()
	job := readCI(t).Jobs["engines"]
	raw, err := os.ReadFile("docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var compose struct{ Services map[string]any }
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		t.Fatal(err)
	}
	// the wire driver of an engine: the job's steps choose it by the first engine of the job
	wire := func(engine string) string {
		for _, p := range []string{"postgres", "cockroach", "yugabyte"} {
			if strings.HasPrefix(engine, p) {
				return "pgxwire"
			}
		}
		return "mysqlwire"
	}
	served := []string{"postgres18"} // and those of the engines job
	for _, set := range job.engines() {
		engines := strings.Split(set, ",")
		if len(engines) > 2 || len(engines) > 1 && !slices.Contains(job.Strategy.Matrix.Engine, set) {
			t.Errorf("engine job %q: a job runs one engine, or a pair of unsharded ones", set)
		}
		if wire(engines[0]) != wire(engines[len(engines)-1]) {
			t.Errorf("engine job %q: a pair is of engines of one wire driver, which the job's steps test", set)
		}
		served = append(served, engines...)
	}
	slices.Sort(served)
	if got, want := served, slices.Sorted(maps.Keys(compose.Services)); !slices.Equal(got, want) {
		t.Errorf("the engine jobs run %v, docker-compose.yml has %v", got, want)
	}
	shards, others := map[string][]string{}, map[string]int{}
	for _, in := range job.Strategy.Matrix.Include {
		if slices.Contains(job.Strategy.Matrix.Engine, in.Engine) {
			t.Errorf("%s is both in the engine list and split into shards", in.Engine)
		}
		shards[in.Engine] = append(shards[in.Engine], in.Shard)
		if !in.IntegrationOnly {
			others[in.Engine]++
		}
	}
	for engine, got := range shards {
		var want []string
		for k := range len(got) {
			want = append(want, fmt.Sprintf("%d/%d", k+1, len(got)))
		}
		slices.Sort(got)
		if !slices.Equal(got, want) || others[engine] != 1 {
			t.Errorf("%s: shards %v (want %v), %d of them running its other suites (want 1)", engine, got, want, others[engine])
		}
	}
	checkEngineSteps(t, job)
}

// The steps of the engines job that bring an engine up and use it, in the order that keeps the job fast and honest:
// the engines start in the background right after the checkout (before the Go setup, whose time they overlap), are
// waited for exactly once before the first suite, and every suite then runs whether or not another failed, as long as
// the engines are up (the job fails at the end, with every failing suite named by its own step). Each suite runs
// exactly once, and each part of a sharded engine runs its own.
func checkEngineSteps(t *testing.T, job ciJob) {
	t.Helper()
	const whenUp = "${{ !cancelled() && steps.up.outcome == 'success'"
	count := map[string]int{}
	var start, setup, wait, firstSuite = -1, -1, -1, -1
	for i, s := range job.Steps {
		switch {
		case strings.Contains(s.Run, "scripts/ci-engines.sh start"):
			count["start"]++
			start = i
			if strings.TrimSpace(s.Run) != "scripts/ci-engines.sh start ${{ matrix.engine }}" {
				t.Errorf("step %q: run %q", s.Name, s.Run)
			}
		case s.Uses == "./.github/actions/go":
			count["setup"]++
			setup = i
		case strings.Contains(s.Run, "scripts/ci-engines.sh wait"):
			count["wait"]++
			wait = i
			if s.ID != "up" || s.If != "" || strings.TrimSpace(s.Run) != "scripts/ci-engines.sh wait" {
				t.Errorf("step %q: id %q, if %q, run %q: the wait must be step `up`, unconditional", s.Name, s.ID, s.If, s.Run)
			}
		case strings.Contains(s.Run, "make test-"):
			if firstSuite < 0 {
				firstSuite = i
			}
			name := strings.Fields(s.Run)[1]
			count[name]++
			var want string
			switch name {
			case "test-integration":
				want = whenUp + " }}"
				if !strings.Contains(s.Run, "SHARD=${{ matrix.shard }}") {
					t.Errorf("step %q: every shard must run the integration suite, its own part: run %q", s.Name, s.Run)
				}
			default:
				if !strings.HasPrefix(s.If, whenUp+" && matrix.integration_only != true") || strings.Contains(s.If, "matrix.shard") {
					t.Errorf("step %q: if %q", s.Name, s.If)
				}
			}
			if want != "" && s.If != want {
				t.Errorf("step %q: if %q, want %q", s.Name, s.If, want)
			}
		}
	}
	for _, step := range []string{"start", "setup", "wait", "test-integration", "test-verify", "test-pgxwire", "test-mysqlwire"} {
		if count[step] != 1 {
			t.Errorf("%d %s steps, want exactly 1", count[step], step)
		}
	}
	if !(0 <= start && start < setup && setup < wait && wait < firstSuite) {
		t.Errorf("step order: engines start %d, Go setup %d, engines up %d, first suite %d: want it in this order", start, setup, wait, firstSuite)
	}
}

// The jobs of PostgreSQL 18 (one per group of suites, each on a runner of its own) start the server right after the
// checkout and run their suites at once (`make test-postgres18-<group>`) in one step, each compiled test waiting for
// the server: no step compiles or waits on its own. Together the groups run every suite exactly once, which is what
// `make test-postgres18` runs on one server.
func TestPostgres18JobsRunEverySuiteOnce(t *testing.T) {
	t.Parallel()
	job := readCI(t).Jobs["engines-postgres18"]
	var got []string
	for _, s := range job.Steps {
		scripted := strings.Contains(s.Run, "ci-engines.sh") || strings.Contains(s.Run, "make ")
		if scripted || s.Uses == "./.github/actions/go" {
			if s.If != "" {
				t.Errorf("step %q: if %q, want it unconditional", s.Name, s.If)
			}
			got = append(got, cmp.Or(s.Run, s.Uses))
		}
	}
	want := []string{
		"scripts/ci-engines.sh start postgres18",
		"./.github/actions/go",
		"make test-postgres18-${{ matrix.suite }} INTEG_TIMEOUT=15m " +
			`GOTESTFLAGS="-v -exec='$PWD/scripts/ci-engines.sh wait'"`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("steps %q, want %q", got, want)
	}

	if _, err := exec.LookPath("make"); err != nil {
		t.Skip(err)
	}
	// the integration suite twice: on pgx's stdlib driver and on pgxwire pools (PG_POOL)
	// and the marketplace's in three parts (TestMarketplacePartsPartitionItsPackages checks that they are a partition)
	wantSuites := []string{"cmd/sqlgen-verify", "examples/marketplace", "examples/marketplace", "examples/marketplace",
		"internal/integration", "internal/integration", "wire/pgxwire"}
	suitesOf := func(target string) (suites []string) {
		// -n lists the commands of the sub-makes too, and runs none
		cmd := exec.Command("make", "-n", target, "GOTESTFLAGS=-exec=probe")
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n %s: %v: %s", target, err, out)
		}
		for line := range strings.Lines(string(out)) {
			_, after, found := strings.Cut(line, " cd ")
			if !found || !strings.Contains(line, "go test ") {
				continue
			}
			module, _, _ := strings.Cut(after, " ")
			suites = append(suites, module)
			if !strings.Contains(line, "-exec=probe") || !strings.Contains(line, "-race") {
				t.Errorf("%s: %s: without the flags of the job or the race detector: %s", target, module, line)
			}
		}
		// a failing suite must not stop the others (make -k)
		if !strings.Contains(string(out), " -k ") {
			t.Errorf("%s: a failing suite must not stop the others (make -k):\n%s", target, out)
		}
		return suites
	}
	var grouped []string
	for _, suite := range job.Strategy.Matrix.Suite {
		grouped = append(grouped, suitesOf("test-postgres18-"+suite)...)
	}
	slices.Sort(grouped)
	if !slices.Equal(grouped, wantSuites) {
		t.Errorf("the jobs of postgres18 test %v, want each once: %v", grouped, wantSuites)
	}
	if all := suitesOf("test-postgres18"); !slices.Equal(slices.Sorted(slices.Values(all)), wantSuites) {
		t.Errorf("make test-postgres18 tests %v, want %v", all, wantSuites)
	}
}

// The race job runs `make test-race-hermetic`: every hermetic suite under the race detector at once (what the jobs
// race and race-sqlite ran), a failing one not stopping the others.
func TestRaceJobRunsEveryHermeticSuite(t *testing.T) {
	t.Parallel()
	var runs []string
	for _, s := range readCI(t).Jobs["race"].Steps {
		if f := strings.Fields(s.Run); len(f) > 1 && f[0] == "make" && !strings.HasSuffix(f[1], "-build") {
			runs = append(runs, s.Run)
		}
	}
	if want := []string{"make test-race-hermetic"}; !slices.Equal(runs, want) {
		t.Errorf("the race job runs %q, want %q", runs, want)
	}
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip(err)
	}
	cmd := exec.Command("make", "-n", "test-race-hermetic")
	cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n test-race-hermetic: %v: %s", err, out)
	}
	var suites []string
	for line := range strings.Lines(string(out)) {
		if !strings.Contains(line, "go test ") {
			continue
		}
		module := "."
		if _, after, found := strings.Cut(line, "cd "); found {
			module, _, _ = strings.Cut(after, " ")
		}
		if _, after, found := strings.Cut(line, "-run "); found {
			run, _, _ := strings.Cut(after, " ")
			module += " " + run
		}
		suites = append(suites, module)
		if !strings.Contains(line, " -race ") || !strings.Contains(line, " -count=1 ") {
			t.Errorf("without the race detector or -count=1: %s", line)
		}
	}
	slices.Sort(suites)
	want := []string{".", "cmd/sqlgen-verify", "internal/integration 'TestFuzz'", "internal/integration '^TestVerify'",
		"wire/mysqlwire", "wire/pgxwire"}
	if !slices.Equal(suites, want) {
		t.Errorf("make test-race-hermetic tests %q, want %q", suites, want)
	}
	if !strings.Contains(string(out), " -k ") {
		t.Errorf("a failing suite must not stop the others (make -k):\n%s", out)
	}
}

// Every job of ciWorkflows times itself against a recorded budget, and every budget belongs to a job. What is
// measured is what scripts/ci-budgets.txt defines: from the job's clock to its last test step.
func TestEveryCIJobHasATimeBudget(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(budgetsFile)
	if err != nil {
		t.Fatal(err)
	}
	const definition = "from the job's clock (after the checkout) to its last test step"
	if !strings.Contains(string(raw), definition) {
		t.Errorf("%s no longer says a budget is measured %q: change what the workflows measure, and this test, with it",
			budgetsFile, definition)
	}
	var jobs []string
	for name, job := range readCI(t).Jobs {
		// the clock starts right after the checkout
		if len(job.Steps) < 3 || !strings.HasPrefix(job.Steps[0].Uses, "actions/checkout@") ||
			strings.TrimSpace(job.Steps[1].Run) != `scripts/ci-budget.sh clock >> "$GITHUB_ENV"` {
			t.Errorf("job %s: the second step does not start the job clock", name)
		}
		label := name
		names := []string{name}
		if engines := job.engines(); len(engines) > 0 {
			label, names = name+"-${{ matrix.engine }}", nil
			for _, e := range engines {
				names = append(names, name+"-"+e)
			}
		}
		if suites := job.Strategy.Matrix.Suite; len(suites) > 0 {
			label, names = name+"-${{ matrix.suite }}", nil
			for _, s := range suites {
				names = append(names, name+"-"+s)
			}
		}
		checkBudgetSteps(t, name, label, job)
		jobs = append(jobs, names...)
	}
	budgets := readBudgets(t)
	for _, j := range jobs {
		if _, ok := budgets[j]; !ok {
			t.Errorf("%s: no budget for job %s", budgetsFile, j)
		}
	}
	for j := range budgets {
		if !slices.Contains(jobs, j) {
			t.Errorf("%s: %s is not a job of %s", budgetsFile, j, ciWorkflows)
		}
	}
}

// checkBudgetSteps checks the end of a job: the last test step, the clock stop, the steps that only fill the cache,
// the budget check, and the steps that run on failure. The cache is thus neither measured nor, when the check fails
// the job, left unsaved.
func checkBudgetSteps(t *testing.T, name, label string, job ciJob) {
	t.Helper()
	const (
		stopClock = `scripts/ci-budget.sh stop >> "$GITHUB_ENV"`
		fillCache = "github.ref == 'refs/heads/main' || steps.go.outputs.restored == ''"
	)
	check := fmt.Sprintf(`scripts/ci-budget.sh %s "$CI_STARTED" "$CI_ENDED" "${{ steps.go.outputs.restored }}"`, label)
	index := func(run string) int {
		return slices.IndexFunc(job.Steps, func(s ciStep) bool { return strings.TrimSpace(s.Run) == run && s.If == "" })
	}
	stop, checked := index(stopClock), index(check)
	if stop < 1 || checked <= stop {
		t.Errorf("job %s: want an unconditional step %q and after it one running %q", name, stopClock, check)
		return
	}
	// a `make` target other than a *-build one tests something
	last := strings.Fields(job.Steps[stop-1].Run)
	if len(last) < 2 || last[0] != "make" || strings.HasSuffix(last[1], "-build") {
		t.Errorf("job %s: the clock stops after %q, not right after the last test step", name, job.Steps[stop-1].Run)
	}
	for i, s := range job.Steps {
		step := cmp.Or(s.Name, s.Run, s.Uses)
		switch {
		case i < stop && s.If == fillCache:
			t.Errorf("job %s: step %q only fills the cache, yet is measured: move it after the clock stop", name, step)
		case stop < i && i < checked && s.If != fillCache:
			t.Errorf("job %s: step %q runs after the clock stop, so no budget covers it", name, step)
		case checked < i && s.If != "failure()":
			t.Errorf("job %s: step %q is skipped when the budget check fails the job", name, step)
		}
	}
}

func TestCIBudgetScript(t *testing.T) {
	t.Parallel()
	if info, err := os.Stat("scripts/ci-budget.sh"); err != nil || info.Mode()&0o100 == 0 {
		t.Fatalf("the workflows run scripts/ci-budget.sh directly, so it must be an executable file: %v", err)
	}
	budgets := filepath.Join(t.TempDir(), "budgets.txt")
	if err := os.WriteFile(budgets, []byte("# job seconds\nquick 1000 # recorded 1\nslow 5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		args []string
		ok   bool
		says string
	}{
		{"within", []string{"quick", "100", "110"}, true, "quick: 10s of a 1000s budget"},
		{"exactly the budget", []string{"slow", "100", "105"}, true, "slow: 5s of a 5s budget"},
		{"over", []string{"slow", "100", "106"}, false, "::error::slow took 6s"},
		{"over with a restored cache", []string{"slow", "100", "160", "go-race-1"}, false, "::error::"},
		{"over, building from nothing", []string{"slow", "100", "160", ""}, true, "::warning::slow took 60s"},
		{"within, building from nothing", []string{"quick", "100", "101", ""}, true, "quick:"},
		{"unknown job", []string{"qui", "100", "101"}, false, "qui has no budget"},
		{"no end", []string{"quick", "100"}, false, "usage:"},
		{"clock never stopped", []string{"quick", "100", ""}, false, "not a time"},
		{"clock never started", []string{"quick", "", "101"}, false, "not a time"},
		{"not a number", []string{"quick", "100", "1e3"}, false, "not a time"},
		{"ends before it starts", []string{"quick", "101", "100"}, false, "ends before it starts"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command("sh", append([]string{"scripts/ci-budget.sh"}, c.args...)...)
			cmd.Env = append(os.Environ(), "BUDGETS="+budgets, "CI_CPU=")
			out, err := cmd.CombinedOutput()
			said := string(out)
			if (err == nil) != c.ok || !strings.Contains(said, c.says) || strings.Contains(said, "runner:") {
				t.Errorf("%v: err = %v, output %q, want success %v and %q (and no runner report without CI_CPU)",
					c.args, err, out, c.ok, c.says)
			}
		})
	}

	// `clock` and `stop` take the time and the CPU counters (busy and all jiffies, µs waited for a core), from which
	// the check reports how busy the runner was over the job's time; counters it cannot read leave the check as it is.
	t.Run("clock", func(t *testing.T) {
		t.Parallel()
		if _, err := os.Stat("/proc/stat"); err != nil {
			t.Skip("the runners are Linux: ", err)
		}
		env := map[string]string{}
		for _, mode := range []string{"clock", "stop"} {
			out, err := exec.Command("sh", "scripts/ci-budget.sh", mode).Output()
			if err != nil {
				t.Fatal(err)
			}
			for line := range strings.Lines(string(out)) {
				k, v, _ := strings.Cut(strings.TrimSpace(line), "=")
				env[k] = v
			}
		}
		if len(env) != 4 || len(strings.Fields(env["CI_CPU"])) != 3 || len(strings.Fields(env["CI_CPU_ENDED"])) != 3 {
			t.Fatalf("clock, stop: %v, want CI_STARTED, CI_CPU, CI_ENDED, CI_CPU_ENDED (busy, all, waited)", env)
		}
		for _, k := range []string{"CI_STARTED", "CI_ENDED"} {
			at, err := strconv.ParseInt(env[k], 10, 64)
			if now := time.Now().Unix(); err != nil || at < now-60 || at > now {
				t.Fatalf("%s=%q, want the time now (%d): %v", k, env[k], now, err)
			}
		}
		for _, c := range []struct{ started, ended, says string }{
			{"100 1000 0", "300 1400 2000000", " cores 50% busy, tasks waiting for a core 100% of the time, over 2s"},
			{"0 0 0", "100 400 1000000", " cores 25% busy, tasks waiting for a core 50% of the time, over 2s"},
			{env["CI_CPU"], env["CI_CPU_ENDED"], "% of the time, over 2s"},
			{"100 1000 0", "100 1000 0", ""}, // no time passed on the counters
			{"garbage", "300 1400 2000000", ""},
			{"100 1000 0", "", ""},
		} {
			cmd := exec.Command("sh", "scripts/ci-budget.sh", "quick", "100", "102")
			cmd.Env = append(os.Environ(), "BUDGETS="+budgets, "CI_CPU="+c.started, "CI_CPU_ENDED="+c.ended)
			out, err := cmd.CombinedOutput()
			report := strings.Contains(string(out), "runner: ")
			if err != nil || report != (c.says != "") || !strings.Contains(string(out), c.says) {
				t.Errorf("CI_CPU=%q CI_CPU_ENDED=%q: err = %v, output %q, want %q",
					c.started, c.ended, err, out, c.says)
			}
		}
	})
}

// scripts/ci-engines.sh starts `make engines-up` detached (so it returns while the engines are still coming up);
// `wait` replays its output with its exit status, and `wait COMMAND...` runs the command once the engines are up.
func TestCIEnginesScript(t *testing.T) {
	t.Parallel()
	if info, err := os.Stat("scripts/ci-engines.sh"); err != nil || info.Mode()&0o100 == 0 {
		t.Fatalf("engines.yml runs scripts/ci-engines.sh directly, so it must be an executable file: %v", err)
	}
	for _, tool := range []string{"setsid", "mkfifo"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip("the script is for the Linux runners: ", err)
		}
	}
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		status int
	}{{"up", 0}, {"failed", 3}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			bin := t.TempDir()
			release := filepath.Join(bin, "release")
			if out, err := exec.Command("mkfifo", release).CombinedOutput(); err != nil {
				t.Fatalf("mkfifo: %v: %s", err, out)
			}
			// the engines come up when the test says so: until then `make engines-up` is still running
			fake := fmt.Sprintf("#!/bin/sh\nread _ < %q\necho \"make $*\"\nexit %d\n", release, c.status)
			if err := os.WriteFile(filepath.Join(bin, "make"), []byte(fake), 0o700); err != nil {
				t.Fatal(err)
			}
			run := func(ctx context.Context, args ...string) (string, int) {
				cmd := exec.CommandContext(ctx, filepath.Join(root, "scripts/ci-engines.sh"), args...)
				cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "RUNNER_TEMP="+bin)
				out, err := cmd.CombinedOutput()
				if exitErr, ok := err.(*exec.ExitError); ok {
					return string(out), exitErr.ExitCode()
				}
				if err != nil {
					t.Fatal(err)
				}
				return string(out), 0
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if out, code := run(ctx, "start", "cockroach"); out != "" || code != 0 {
				t.Fatalf("start: exit %d, output %q: it must return at once, while the engines are not up, and silently", code, out)
			}
			released := make(chan error, 1)
			go func() { released <- os.WriteFile(release, []byte("up\n"), 0o600) }()
			// the first wait is the one `go test -exec` makes: the command (here one that exits with 7) runs only on
			// engines that came up, and then its output and status are all there is
			out, code := run(ctx, "wait", "sh", "-c", `echo "ran $1"; exit 7`, "sh", "a test")
			if c.status == 0 {
				if out != "ran a test\n" || code != 7 {
					t.Errorf("wait COMMAND: exit %d (want 7), output %q (want the command's alone)", code, out)
				}
			} else if code != c.status || strings.Contains(out, "ran") ||
				!strings.Contains(out, "make engines-up ENGINES=cockroach") {
				t.Errorf("wait COMMAND: exit %d (want %d), output %q: the command must not run", code, c.status, out)
			}
			if err := <-released; err != nil {
				t.Error(err)
			}
			out, code = run(ctx, "wait")
			if code != c.status || !strings.Contains(out, "make engines-up ENGINES=cockroach") {
				t.Errorf("wait: exit %d (want %d), output %q", code, c.status, out)
			}
		})
	}
	out, err := exec.Command(filepath.Join(root, "scripts/ci-engines.sh"), "bogus").CombinedOutput()
	if exitErr, ok := err.(*exec.ExitError); !ok || exitErr.ExitCode() != 2 {
		t.Errorf("unknown command: %v, %q, want exit 2", err, out)
	}
}

// The coverage gate of a wire driver applies to each engine of a comma separated list on its own: a pair of engines
// sharing a CI runner must not pass because the other engine covers what this one does not.
func TestWireDriversAreGatedPerEngine(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip(err)
	}
	for _, c := range []struct{ target, module, engines string }{
		{"test-mysqlwire", "mysqlwire", "mysql84,mysql97"},
		{"test-pgxwire", "pgxwire", "postgres15,postgres18"},
	} {
		t.Run(c.target, func(t *testing.T) {
			t.Parallel()
			out, err := exec.Command("make", "-n", c.target, "ENGINES="+c.engines).CombinedOutput() // -n: print, do not run
			if err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			for _, engine := range strings.Split(c.engines, ",") {
				run := fmt.Sprintf("cd wire/%s && SQLGEN_ENGINES=%s go test", c.module, engine)
				gate := fmt.Sprintf(`if [ -n "%s" ]; then cd wire/%s && ../../scripts/covgate.sh cover.out 90 %s;`, engine, c.module, c.module)
				if strings.Count(string(out), run) != 1 || strings.Count(string(out), gate) != 1 || strings.Index(string(out), run) > strings.Index(string(out), gate) {
					t.Errorf("%s: want one test run of %s followed by its own coverage gate in:\n%s", c.engines, engine, out)
				}
			}
		})
	}
}

// The engine suites' t.Parallel width (PARALLEL) is 8 per engine of ENGINES, as a test runs its engines one after the
// other (a pair in a CI job keeps each server as busy as alone), and 4 with YugabyteDB among them (or all engines).
func TestParallelWidthIsPerEngine(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip(err)
	}
	for engines, want := range map[string]string{"": "4", "sqlite": "8", "mysql84": "8", "mysql84,mysql97": "16",
		"yugabyte": "4", "postgres15,yugabyte": "4", "postgres15,mysql84,tidb": "24"} {
		cmd := exec.Command("make", "-n", "test-verify", "ENGINES="+engines)
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), " -parallel "+want+" ") {
			t.Errorf("ENGINES=%q: %v: want -parallel %s in %s", engines, err, want, out)
		}
	}
}

// The parts of the marketplace's tests that the jobs of postgres18 run (MARKETPLACE_PART) are a partition of its
// packages: every package is in exactly one, and none is empty (rest is whatever the others are not, new packages
// included).
func TestMarketplacePartsPartitionItsPackages(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip(err)
	}
	list := func(part string) []string {
		cmd := exec.Command("make", "-s", "marketplace-packages", "MARKETPLACE_PART="+part)
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=")
		var stderr strings.Builder
		cmd.Stderr = &stderr // go list reports "go: downloading ..." there when the module cache is cold (nightly)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("make marketplace-packages MARKETPLACE_PART=%s: %v: %s%s", part, err, out, stderr.String())
		}
		return strings.Fields(string(out))
	}
	var union []string
	for _, part := range []string{"app", "slow", "rest"} {
		packages := list(part)
		if len(packages) == 0 {
			t.Errorf("the part %s lists no package", part)
		}
		union = append(union, packages...)
	}
	slices.Sort(union)
	if all := list(""); !slices.Equal(union, slices.Sorted(slices.Values(all))) {
		t.Errorf("the parts list %v, want every package once: %v", union, all)
	}
}

// cache.sh trim keeps of the restored caches what the next run needs: the build cache entries Go used or wrote (Go
// dates them to the present, cache.sh mark having dated them back), and the modules but their zips.
func TestCIGoCacheScript(t *testing.T) {
	t.Parallel()
	script, err := filepath.Abs(".github/actions/go/cache.sh")
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(script); err != nil || info.Mode()&0o100 == 0 {
		t.Fatalf("action.yml and ci.yml run %s directly, so it must be an executable file: %v", script, err)
	}
	dir := t.TempDir()
	gocache, modcache, temp := filepath.Join(dir, "gocache"), filepath.Join(dir, "mod"), filepath.Join(dir, "tmp")
	run := func(args ...string) (string, int) {
		cmd := exec.Command(script, args...)
		cmd.Env = append(os.Environ(), "GOCACHE="+gocache, "GOMODCACHE="+modcache, "RUNNER_TEMP="+temp)
		out, err := cmd.CombinedOutput()
		if exitErr, ok := err.(*exec.ExitError); ok {
			return string(out), exitErr.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return string(out), 0
	}
	if out, code := run(); code != 1 || !strings.Contains(out, "usage") {
		t.Errorf("no argument: exit %d, %q; want 1 and the usage", code, out)
	}
	if err := os.Mkdir(temp, 0o755); err != nil {
		t.Fatal(err)
	}
	if out, code := run("trim"); code == 0 || !strings.Contains(out, "mark") {
		t.Errorf("trim before mark: exit %d, %q; want a failure that says to mark", code, out)
	}
	if out, code := run("mark"); code != 0 { // a cold cache: no build cache yet
		t.Fatalf("mark with no build cache: exit %d: %s", code, out)
	}
	// Entries are GOCACHE/xx/<hash>-a or -d; a -d of `go run` is the directory of the executable, which Go dates
	// when it uses it (markUsed in Go's cmd/go/internal/cache). GOCACHE's own files sit at its top.
	restored := []string{
		"gocache/README", "gocache/trim.txt", "gocache/00/used-a", "gocache/00/unused-a", "gocache/00/unused-d",
		"gocache/01/used-d/prog", "gocache/01/unused-d/prog",
		"mod/ex.com/m@v1/x.go", "mod/cache/download/ex.com/m/@v/v1.zip", "mod/cache/download/ex.com/m/@v/v1.ziphash",
		"mod/cache/download/ex.com/m/@v/v1.mod",
	}
	entries := []string{"00/used-a", "00/unused-a", "00/unused-d", "01/used-d", "01/unused-d"}
	// as the restore leaves them: dated as they were saved, by a run of main minutes before, often
	saved := time.Now().Add(-10 * time.Minute)
	for _, f := range restored {
		p := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(f), 0o444); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range append(restored, "gocache/01/used-d", "gocache/01/unused-d") {
		if err := os.Chtimes(filepath.Join(dir, f), saved, saved); err != nil {
			t.Fatal(err)
		}
	}
	if out, code := run("mark"); code != 0 {
		t.Fatalf("mark: exit %d: %s", code, out)
	}
	// Go dates an entry it uses to the present only if it is dated over an hour back (mtimeInterval in Go's
	// cmd/go/internal/cache), so every entry must be by now.
	for _, e := range entries {
		if info, err := os.Stat(filepath.Join(gocache, e)); err != nil || time.Since(info.ModTime()) <= time.Hour {
			t.Errorf("after mark, %s is not dated over an hour back: %v", e, err)
		}
	}
	// The note is dated back so that what the job does next is newer than it however coarse the clock.
	note := filepath.Join(temp, "go-cache-restored")
	if err := os.Chtimes(note, time.Now().Add(-time.Minute), time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	// the job: Go uses an entry and an executable (dating them to the present) and writes an entry
	now := time.Now()
	for _, e := range []string{"00/used-a", "01/used-d"} {
		if err := os.Chtimes(filepath.Join(gocache, e), now, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(gocache, "00/new-o"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if out, code := run("trim"); code != 0 {
		t.Fatalf("trim: exit %d: %s", code, out)
	}
	want := []string{
		"gocache/00/new-o", "gocache/00/used-a", "gocache/01/used-d/prog", "gocache/README", "gocache/trim.txt",
		"mod/cache/download/ex.com/m/@v/v1.mod", "mod/cache/download/ex.com/m/@v/v1.ziphash", "mod/ex.com/m@v1/x.go",
	}
	var got []string
	err = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasPrefix(p, temp) {
			rel, _ := filepath.Rel(dir, p)
			got = append(got, filepath.ToSlash(rel))
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("after trim: %q\nwant %q", got, want)
	}
	// an executable's entry goes whole: an empty one is an invalid entry to Go
	if _, err := os.Stat(filepath.Join(gocache, "01/unused-d")); !os.IsNotExist(err) {
		t.Errorf("after trim, the unused executable's entry is still there: %v", err)
	}
}
