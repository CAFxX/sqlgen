package sqlgen

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

func compileFor(t *testing.T, family, sql string) *compiledStmt {
	t.Helper()
	cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql}, stmtDialect{known: true, style: engineStyle[family], family: family})
	if err != nil {
		t.Fatal(err)
	}
	cs.Dollar = engineStyle[family] == rt.DialectDollar
	return cs
}

// slotParams lists the Slot.Param of every scalar slot of d, its blocks included, in slot order.
func slotParams(d *rt.QueryDescriptor) []uint8 {
	var out []uint8
	for _, sl := range d.Slots {
		switch sl.Kind {
		case rt.SlotScalar:
			out = append(out, sl.Param)
		case rt.SlotOptBlock:
			out = append(out, slotParams(sl.Inner)...)
		}
	}
	return out
}

func paramNames(cs *compiledStmt, idx []int) []string {
	var out []string
	for _, i := range idx {
		out = append(out, cs.Params[i].RawName)
	}
	return out
}

const shareSQL = "SELECT t.a:int64 FROM t WHERE {?F: t.z = :t:int64 AND} t.x = :t AND t.y = :u:string AND t.w = :u " +
	"AND t.v = :once:int64 AND t.s IN (:ids:[]int64) AND t.r IN (:ids) AND t.f = :f:Arg[int64] AND t.g = :f"

// The parameters whose mentions could share one $N: on the $N dialects, mentioned twice or more as a value,
// never a slice, a parameter mentioned once or a forwarded one; nothing on the ? dialects.
func TestRepeatedParams(t *testing.T) {
	t.Parallel()
	for _, family := range []string{"postgres", "cockroachdb", "mysql", "mariadb", "sqlite"} {
		got := paramNames(compileFor(t, family, shareSQL), repeatedParams(compileFor(t, family, shareSQL)))
		want := []string{"t", "u"}
		if engineStyle[family] != rt.DialectDollar {
			want = nil
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", family, got, want)
		}
	}
}

// A share proof shares the parameters it lists for the SQL it was made from, numbered in the order of their
// first mention; a proof of other SQL shares nothing; a listed parameter that cannot share is an error.
func TestApplyShareProof(t *testing.T) {
	t.Parallel()
	fp := plan.Fingerprint(shareSQL)
	for _, tc := range []struct {
		name   string
		entry  *plan.ShareEntry
		params string // the Slot.Param of every scalar slot
		stale  bool
		err    string
	}{
		{name: "none", params: "[0 0 0 0 0 0 0]"},
		{name: "both", entry: &plan.ShareEntry{Fingerprint: fp, Params: []string{"u", "t"}}, params: "[1 1 2 2 0 0 0]"},
		{name: "one", entry: &plan.ShareEntry{Fingerprint: fp, Params: []string{"u"}}, params: "[0 0 1 1 0 0 0]"},
		{name: "stale", entry: &plan.ShareEntry{Fingerprint: plan.Fingerprint(shareSQL + " "), Params: []string{"t"}}, params: "[0 0 0 0 0 0 0]", stale: true},
		{name: "once", entry: &plan.ShareEntry{Fingerprint: fp, Params: []string{"t", "once"}}, err: "does not mention :once more than once"},
		{name: "slice", entry: &plan.ShareEntry{Fingerprint: fp, Params: []string{"ids"}}, err: ":ids"},
		{name: "forwarded", entry: &plan.ShareEntry{Fingerprint: fp, Params: []string{"f"}}, err: ":f"},
		{name: "unknown", entry: &plan.ShareEntry{Fingerprint: fp, Params: []string{"nope"}}, err: ":nope"},
	} {
		cs := compileFor(t, "postgres", shareSQL)
		var entry plan.ShareEntry
		if tc.entry != nil {
			entry = *tc.entry
		}
		err := applyShareProof(cs, shareSQL, entry, tc.entry != nil)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: error %v, want %q", tc.name, err, tc.err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := fmt.Sprint(slotParams(blockDescriptor(cs))); got != tc.params || cs.staleProof != tc.stale {
			t.Errorf("%s: Param %s stale %v, want %s %v", tc.name, got, cs.staleProof, tc.params, tc.stale)
		}
	}
}

// Slot.Param numbers at most math.MaxUint8 parameters; the others keep one placeholder per mention.
func TestApplyShareProofBound(t *testing.T) {
	t.Parallel()
	const n = math.MaxUint8 + 2
	var where, names []string
	for i := range n {
		where = append(where, fmt.Sprintf("t.x = :p%d:int64 AND t.y = :p%d", i, i))
		names = append(names, "p"+strconv.Itoa(i))
	}
	sql := "SELECT t.a:int64 FROM t WHERE " + strings.Join(where, " AND ")
	cs := compileFor(t, "postgres", sql)
	if err := applyShareProof(cs, sql, plan.ShareEntry{Fingerprint: plan.Fingerprint(sql), Params: names}, true); err != nil {
		t.Fatal(err)
	}
	if len(cs.shares) != math.MaxUint8 {
		t.Fatalf("%d shared parameters, want %d", len(cs.shares), math.MaxUint8)
	}
	got := slotParams(blockDescriptor(cs))
	for k, p := range got {
		want := uint8(0)
		if k/2 < math.MaxUint8 {
			want = uint8(k/2 + 1)
		}
		if p != want {
			t.Fatalf("slot %d: Param %d, want %d", k, p, want)
		}
	}
	if len(got) != 2*n {
		t.Fatalf("%d scalar slots", len(got))
	}
}

// randomShareSQL writes a statement whose parameters are mentioned at random in nested optional blocks, and
// once more at the end, outside every block (a parameter used only by sibling blocks is refused).
func randomShareSQL(rng *rand.Rand) string {
	const params = 4
	declared := map[int]bool{}
	mention := func() string {
		p := rng.IntN(params)
		s := fmt.Sprintf(" AND t.c%d = :p%d", rng.IntN(9), p)
		if !declared[p] {
			declared[p] = true
			s += ":int64"
		}
		return s
	}
	blocks := 0
	var items func(depth int) string
	items = func(depth int) string {
		var b strings.Builder
		for range 1 + rng.IntN(4) {
			switch r := rng.IntN(10); {
			case r < 2 && depth == 0 && blocks < 5: // blocks do not nest
				blocks++
				fmt.Fprintf(&b, " {?B%d: AND TRUE%s}", blocks, items(depth+1))
			case r == 2 && !declared[-1]:
				declared[-1] = true
				b.WriteString(" AND t.s IN (:ids:[]int64)")
			default:
				b.WriteString(mention())
			}
		}
		return b.String()
	}
	sql := "SELECT t.a:int64 FROM t WHERE TRUE" + items(0)
	for p := range params {
		if declared[p] {
			sql += fmt.Sprintf(" AND t.e = :p%d", p)
		}
	}
	return sql
}

var dollarNum = regexp.MustCompile(`\$([0-9]+)`)

func placeholderNums(t *testing.T, sql string) []int {
	t.Helper()
	var out []int
	for _, m := range dollarNum.FindAllStringSubmatch(sql, -1) {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

// expandBySteps runs the expansion emitArgExpansion writes for cs (its shareActions) with the blocks of mask:
// the parameter of every argument it appends, in order.
func expandBySteps(cs *compiledStmt, mask uint64) []string {
	steps, _ := shareActions(cs)
	sent := map[int]bool{}
	var out []string
	var walk func(blk *parsedBlock)
	walk = func(blk *parsedBlock) {
		for i := range blk.Slots {
			sl := &blk.Slots[i]
			switch sl.Kind {
			case rt.SlotScalar:
				step := steps[sl]
				if step.action == shareSkip || (step.action == shareFirstRun && sent[sl.ParamIdx]) {
					continue
				}
				out = append(out, ":"+cs.Params[sl.ParamIdx].RawName)
				if step.record {
					sent[sl.ParamIdx] = true
				}
			case rt.SlotSlice:
				for range planSliceLen {
					out = append(out, ":"+cs.Params[sl.ParamIdx].RawName)
				}
			case rt.SlotOptBlock:
				if mask&(1<<sl.FlagBit) != 0 {
					walk(sl.Inner)
				}
			}
		}
	}
	walk(&cs.Root)
	return out
}

func argNames(args []plan.Arg) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = a.Name
	}
	return out
}

// Property: for random statements with every repeated parameter shared, and every combination of their
// blocks, the generated expansion (shareActions), the verification plan (planArgs) and the renderer agree:
// the expansion appends what the plan binds, the shared SQL takes exactly those arguments, and every one of
// its placeholders is bound to the parameter the same placeholder of the unshared SQL is bound to.
func TestSharePropertyExpansionAgreesWithRenderer(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 11))
	shared, firstRuns := 0, 0
	for i := range 400 {
		sql := randomShareSQL(rng)
		cs := compileFor(t, "postgres", sql)
		names := paramNames(cs, repeatedParams(cs))
		if err := applyShareProof(cs, sql, plan.ShareEntry{Fingerprint: plan.Fingerprint(sql), Params: names}, true); err != nil {
			t.Fatalf("case %d %q: %v", i, sql, err)
		}
		steps, _ := shareActions(cs)
		for _, s := range steps {
			if s.action == shareFirstRun {
				firstRuns++
			}
		}
		desc, plain := blockDescriptor(cs), buildDescriptor(cs, &cs.Root, true, nil)
		for mask := range uint64(1) << len(cs.Blocks) {
			in := rt.RenderInput{FlagMask: mask, SliceLens: repeatInt(planSliceLen, cs.TotalSlices)}
			args := argNames(planArgs(cs, in, nil, rt.DialectDollar, true))
			if got := expandBySteps(cs, mask); !slices.Equal(got, args) {
				t.Fatalf("case %d mask %b %q: the expansion appends %v, the plan binds %v", i, mask, sql, got, args)
			}
			plainArgs := argNames(planArgs(cs, in, nil, rt.DialectDollar, false))
			got := placeholderNums(t, rt.BuildComposedSQL(desc, &in, rt.DialectDollar))
			want := placeholderNums(t, rt.BuildComposedSQL(plain, &in, rt.DialectDollar))
			if len(got) != len(want) || len(want) != len(plainArgs) {
				t.Fatalf("case %d mask %b: %d shared and %d unshared placeholders, %d unshared arguments", i, mask, len(got), len(want), len(plainArgs))
			}
			for k := range got {
				if got[k] < 1 || got[k] > len(args) || args[got[k]-1] != plainArgs[want[k]-1] {
					t.Fatalf("case %d mask %b %q: placeholder %d is $%d of %v, want %s", i, mask, sql, k, got[k], args, plainArgs[want[k]-1])
				}
			}
			uniq := slices.Compact(slices.Sorted(slices.Values(got)))
			if len(uniq) != len(args) || (len(uniq) > 0 && uniq[len(uniq)-1] != len(args)) {
				t.Fatalf("case %d mask %b: placeholders %v do not take exactly the %d arguments", i, mask, uniq, len(args))
			}
			shared += len(plainArgs) - len(args)
		}
	}
	if shared == 0 || firstRuns == 0 {
		t.Fatalf("the cases shared %d arguments, %d mentions maybe first", shared, firstRuns)
	}
}

// writeShareConfig writes a configuration (dialect, share_proof: sqlgen.shares) and, unless proof is "", its
// share proof into a new directory, and returns the configuration's path.
func writeShareConfig(t *testing.T, dialect, statements, proof string) string {
	t.Helper()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "sqlgen.yaml")
	if err := os.WriteFile(cfg, []byte("package: p\ndialect: "+dialect+"\nshare_proof: sqlgen.shares\nstatements:\n"+statements), 0o644); err != nil {
		t.Fatal(err)
	}
	if proof != "" {
		if err := os.WriteFile(filepath.Join(dir, "sqlgen.shares"), []byte(proof), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

const shareStatement = `  - name: S
    kind: many
    sql: |
      SELECT t.a:int64 FROM t WHERE {?F: t.z = :t:int64 AND} t.x = :t AND t.y = :u:string AND t.w = :u
`

var shareStatementSQL = "SELECT t.a:int64 FROM t WHERE {?F: t.z = :t:int64 AND} t.x = :t AND t.y = :u:string AND t.w = :u\n"

// The generated code of a proven statement: its slots carry Param, its expansion appends each shared value
// once (a mention that may be the first under a variable), and its header states the contract.
func TestGenerateWithShareProof(t *testing.T) {
	t.Parallel()
	proof := string(plan.FormatShareProof([]plan.ShareEntry{{Statement: "S", Fingerprint: plan.Fingerprint(shareStatementSQL), Params: []string{"t", "u"}}}))
	cfg, err := ParseYAMLFile(writeShareConfig(t, "postgres", shareStatement, proof))
	if err != nil {
		t.Fatal(err)
	}
	src, err := Generate(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"sqlgen-verify proved\n// that the database it verified types every mention alike (share proof sqlgen.shares)",
		"{Kind: rt.SlotScalar, Param: 1}",
		"{Kind: rt.SlotScalar, Param: 2}",
		"\tvar sentT bool\n\tif p.blocks&(1<<0) != 0 {\n\t\t*dst = append(*dst, p.T)\n\t\tsentT = true\n\t}\n\tif !sentT {\n\t\t*dst = append(*dst, p.T)\n\t}\n\t*dst = append(*dst, p.U)\n\treturn nil",
	} {
		if !strings.Contains(string(src), want) {
			t.Errorf("the generated code lacks %q", want)
		}
	}
}

// A configuration's share proof: a missing file or a stale entry shares nothing; a malformed or unreadable
// one, or one on a ? dialect, is an error located at share_proof.
func TestShareProofConfig(t *testing.T) {
	t.Parallel()
	fp := plan.Fingerprint(shareStatementSQL)
	for _, tc := range []struct {
		name, dialect, proof string
		dir                  bool // the share proof is a directory
		shared               bool
		err                  string
	}{
		{name: "missing", dialect: "postgres"},
		{name: "proven", dialect: "postgres", proof: "S " + fp + " t\n", shared: true},
		{name: "stale", dialect: "postgres", proof: "S 0000000000000000 t\n"},
		{name: "other statement", dialect: "postgres", proof: "Gone " + fp + " t\n"},
		{name: "malformed", dialect: "postgres", proof: "S " + fp + "\n", err: "sqlgen.yaml:3: share proof"},
		{name: "unreadable", dialect: "postgres", dir: true, err: "sqlgen.yaml:3: read share proof"},
		{name: "question dialect", dialect: "mysql", err: "sqlgen.yaml:3: share_proof applies to the postgres and cockroachdb dialects only"},
	} {
		path := writeShareConfig(t, tc.dialect, shareStatement, tc.proof)
		if tc.dir {
			if err := os.Mkdir(filepath.Join(filepath.Dir(path), "sqlgen.shares"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		cfg, err := ParseYAMLFile(path)
		if err != nil {
			t.Fatal(err)
		}
		src, err := Generate(cfg)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: error %v, want %q", tc.name, err, tc.err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := strings.Contains(string(src), "Param: 1"); got != tc.shared {
			t.Errorf("%s: shared %v, want %v", tc.name, got, tc.shared)
		}
	}
}

// The verification plan of a configuration with a share proof: per statement the fingerprint, the repeated,
// shared and stale proof; per render the mentions of every repeated parameter (a composed query's under its
// own statement) located in the rendering with one placeholder per mention; and the statements of the proof
// the configuration lacks.
func TestPlanShares(t *testing.T) {
	t.Parallel()
	statements := shareStatement + `  - name: Sub
    kind: subquery
    sql: SELECT t.b:int64 FROM t WHERE t.k = :k:int64 OR t.j = :k
  - name: Outer
    kind: many
    sql: SELECT o.a:int64 FROM o WHERE o.b IN (:q:sqlgen.Query) AND o.c = :c:int64 AND o.d = :c
  - name: Changed
    kind: many
    sql: SELECT t.a:int64 FROM t WHERE t.x = :x:int64 AND t.y = :x
`
	proof := string(plan.FormatShareProof([]plan.ShareEntry{
		{Statement: "S", Fingerprint: plan.Fingerprint(shareStatementSQL), Params: []string{"t"}},
		{Statement: "Changed", Fingerprint: "0123456789abcdef", Params: []string{"x"}},
		{Statement: "Gone", Fingerprint: "0123456789abcdef", Params: []string{"x"}},
	}))
	path := writeShareConfig(t, "postgres", statements, proof)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	p, err := plan.FromYAML(path, data)
	if err != nil {
		t.Fatal(err)
	}
	if p.ShareProof != filepath.Join(filepath.Dir(path), "sqlgen.shares") || fmt.Sprint(p.Unproven) != "[Gone]" {
		t.Fatalf("ShareProof %q Unproven %v", p.ShareProof, p.Unproven)
	}
	byName := map[string]*plan.Statement{}
	for i := range p.Statements {
		byName[p.Statements[i].Name] = &p.Statements[i]
	}
	s := byName["S"]
	if s.Fingerprint != plan.Fingerprint(shareStatementSQL) || fmt.Sprint(s.Repeated, s.Shared, s.StaleProof) != "[:t :u] [:t] false" {
		t.Fatalf("S: %q %v %v %v", s.Fingerprint, s.Repeated, s.Shared, s.StaleProof)
	}
	if c := byName["Changed"]; fmt.Sprint(c.Repeated, c.Shared, c.StaleProof) != "[:x] [] true" {
		t.Fatalf("Changed: %v %v %v", c.Repeated, c.Shared, c.StaleProof)
	}
	// S with its block: t is mentioned twice (shared: one argument), u twice (not shared).
	var r *plan.Render
	for i := range s.Variants {
		if strings.Contains(s.Variants[i].Label, "blocks F") {
			r = &s.Variants[i].Renders[0]
		}
	}
	if r == nil {
		t.Fatal("no variant of S with block F")
	}
	if got := fmt.Sprint(r.Mentions); got != "[{S :t [1 2]} {S :u [3 4]}]" || r.Unshared == r.SQL || len(placeholderNums(t, r.Unshared)) != 4 || len(r.Args) != 3 {
		t.Fatalf("S [blocks F]: mentions %s, %q (unshared %q), %d arguments", got, r.SQL, r.Unshared, len(r.Args))
	}
	// Without the block t is mentioned once, and u's mentions are the SQL's own.
	base := &s.Variants[0].Renders[0]
	if got := fmt.Sprint(base.Mentions); got != "[{S :u [2 3]}]" || base.Unshared != base.SQL {
		t.Fatalf("S [base]: mentions %s, unshared %q of %q", got, base.Unshared, base.SQL)
	}
	o := &byName["Outer"].Variants[0].Renders[0]
	if got := fmt.Sprint(o.Mentions); got != "[{Sub :k [1 2]} {Outer :c [3 4]}]" {
		t.Fatalf("Outer: mentions %s in %q", got, o.Unshared)
	}
}
