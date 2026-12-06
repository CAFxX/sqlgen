package sqlgen_test

import (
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
			Include []struct {
				Engine, Shard   string
				IntegrationOnly bool `yaml:"integration_only"`
			}
		}
	}
	Steps []struct{ Name, Run, Uses, If string }
}

func readCI(t *testing.T) ciWorkflow {
	t.Helper()
	raw, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var w ciWorkflow
	if err := yaml.Unmarshal(raw, &w); err != nil {
		t.Fatal(err)
	}
	return w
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

// Every engine of the compose stack runs in the engines job, and one split into shards runs every shard, each
// once, and its other suites in exactly one of them.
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
	var served []string // the engines of the job, a comma separated pair sharing a runner counted as two
	for _, e := range job.engines() {
		served = append(served, strings.Split(e, ",")...)
	}
	slices.Sort(served)
	if got, want := served, slices.Sorted(maps.Keys(compose.Services)); !slices.Equal(got, want) {
		t.Errorf("the engines job runs %v, docker-compose.yml has %v", got, want)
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
	integration := 0
	for _, s := range job.Steps {
		switch {
		case strings.Contains(s.Run, "make test-integration"):
			integration++
			if s.If != "" || !strings.Contains(s.Run, "SHARD=${{ matrix.shard }}") {
				t.Errorf("step %q: every shard must run the integration suite, its own part: if %q, run %q", s.Name, s.If, s.Run)
			}
		case strings.Contains(s.Run, "make test-marketplace"):
			// not an engine suite of its own: it runs on the one PostgreSQL 18 server that is up anyway
			if s.If != "matrix.engine == 'postgres18'" || !slices.Contains(job.Strategy.Matrix.Engine, "postgres18") {
				t.Errorf("step %q: the marketplace tests run in the postgres18 leg only: if %q", s.Name, s.If)
			}
		case strings.Contains(s.Run, "make test-"):
			if !strings.HasPrefix(s.If, "matrix.integration_only != true") || strings.Contains(s.If, "matrix.shard") {
				t.Errorf("step %q: if %q", s.Name, s.If)
			}
		}
	}
	if integration != 1 {
		t.Errorf("%d integration steps", integration)
	}
}

// Every job of ci.yml times itself against a recorded budget, and every budget belongs to a job.
func TestEveryCIJobHasATimeBudget(t *testing.T) {
	t.Parallel()
	var jobs []string
	for name, job := range readCI(t).Jobs {
		var runs []string
		for _, s := range job.Steps {
			runs = append(runs, s.Run)
		}
		// the clock starts right after the checkout, and the check is the last step that runs on success
		if len(job.Steps) < 3 || !strings.HasPrefix(job.Steps[0].Uses, "actions/checkout@") || !strings.Contains(runs[1], "CI_STARTED=$(date +%s)") {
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
		check := fmt.Sprintf(`scripts/ci-budget.sh %s "$CI_STARTED" "${{ steps.go.outputs.restored }}"`, label)
		i := slices.IndexFunc(runs, func(r string) bool { return strings.TrimSpace(r) == check })
		if i < 0 {
			t.Errorf("job %s: no step runs %s", name, check)
		} else if rest := runs[i+1:]; slices.ContainsFunc(rest, func(r string) bool { return strings.Contains(r, "make test") }) {
			t.Errorf("job %s: tests run after the budget check", name)
		}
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
			t.Errorf("%s: %s is not a job of ci.yml", budgetsFile, j)
		}
	}
}

func TestCIBudgetScript(t *testing.T) {
	t.Parallel()
	if info, err := os.Stat("scripts/ci-budget.sh"); err != nil || info.Mode()&0o100 == 0 {
		t.Fatalf("ci.yml runs scripts/ci-budget.sh directly, so it must be an executable file: %v", err)
	}
	budgets := filepath.Join(t.TempDir(), "budgets.txt")
	if err := os.WriteFile(budgets, []byte("# job seconds\nquick 1000 # recorded 1\nslow 5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ago := func(s int) string { return strconv.FormatInt(time.Now().Unix()-int64(s), 10) }
	for _, c := range []struct {
		name string
		args []string
		ok   bool
		says string
	}{
		{"within", []string{"quick", ago(10)}, true, "of a 1000s budget"},
		{"over", []string{"slow", ago(60)}, false, "::error::slow took"},
		{"over with a restored cache", []string{"slow", ago(60), "go-race-1"}, false, "::error::"},
		{"over, building from nothing", []string{"slow", ago(60), ""}, true, "::warning::slow took"},
		{"within, building from nothing", []string{"quick", ago(1), ""}, true, "quick:"},
		{"unknown job", []string{"qui", ago(1)}, false, "qui has no budget"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command("sh", append([]string{"scripts/ci-budget.sh"}, c.args...)...)
			cmd.Env = append(os.Environ(), "BUDGETS="+budgets)
			out, err := cmd.CombinedOutput()
			if (err == nil) != c.ok || !strings.Contains(string(out), c.says) {
				t.Errorf("%v: err = %v, output %q, want success %v and %q", c.args, err, out, c.ok, c.says)
			}
		})
	}
}

// scripts/ci-engines.sh starts `make engines-up` detached and `wait` replays its output with its exit status.
func TestCIEnginesScript(t *testing.T) {
	t.Parallel()
	if info, err := os.Stat("scripts/ci-engines.sh"); err != nil || info.Mode()&0o100 == 0 {
		t.Fatalf("ci.yml runs scripts/ci-engines.sh directly, so it must be an executable file: %v", err)
	}
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("the script is for the Linux runners: ", err)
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
			fake := fmt.Sprintf("#!/bin/sh\necho \"make $*\"\nexit %d\n", c.status)
			if err := os.WriteFile(filepath.Join(bin, "make"), []byte(fake), 0o700); err != nil {
				t.Fatal(err)
			}
			run := func(args ...string) (string, int) {
				cmd := exec.Command(filepath.Join(root, "scripts/ci-engines.sh"), args...)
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
			if out, code := run("start", "cockroach"); out != "" || code != 0 {
				t.Fatalf("start: exit %d, output %q: it must return at once and silently", code, out)
			}
			out, code := run("wait")
			if code != c.status || !strings.Contains(out, "make engines-up ENGINES=cockroach") {
				t.Errorf("wait: exit %d (want %d), output %q", code, c.status, out)
			}
		})
	}
	if _, code := func() (string, int) {
		out, err := exec.Command(filepath.Join(root, "scripts/ci-engines.sh"), "bogus").CombinedOutput()
		return string(out), err.(*exec.ExitError).ExitCode()
	}(); code != 2 {
		t.Errorf("unknown command: exit %d, want 2", code)
	}
}
