package genrt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// The conditions a MySQL batch evaluates server side are checked against a model of them: random pipelines of
// If chains over random conditions are rendered, and the expressions the batch assigns to its condition
// variables are evaluated (by SQLite, which reads them as MySQL does) over random outcomes of the statements.
// Every operation must be gated open exactly when the model takes its arm.

var (
	modelMany = &QueryDescriptor{Name: "Many", StmtID: 201, StmtVerb: VerbSelect,
		Segments: []string{"SELECT id ", "FROM t WHERE a = ", ""}, Slots: []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}}
	modelOne = &QueryDescriptor{Name: "One", StmtID: 202, StmtVerb: VerbSelect,
		Segments: []string{"SELECT id ", "FROM t WHERE id = ", ""}, Slots: []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}}
	modelExec = &QueryDescriptor{Name: "Exec", StmtID: 203, StmtVerb: VerbUpdate,
		Segments: []string{"UPDATE t SET a = ", "", ""},
		Slots:    []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardWhere}}}
)

// modelCond is a condition as the test built it, next to the PipelineCond the runtime was given.
type modelCond struct {
	kind        condKind // a comparison of the row count, condColPred, condAnd, condOr or condNot
	op          *modelOp // of a leaf
	n           int64    // the count compared with
	col         int      // 1-based, of a condColPred leaf
	left, right *modelCond
}

type modelOp struct {
	index  int
	one    bool                              // a single-row statement counts at most one row
	column func(n int64) (PipelineCond, int) // nil: the statement has no columns to put a condition on
	rows   func(k condKind, n int64) PipelineCond
	cols   int          // condition columns declared on it
	used   map[int]bool // columns some condition of an If reads
	arm    []modelArm   // the arms it is queued in, outermost first

	// one outcome
	count int64
	holds []bool // per column: every row satisfies it
}

// modelArm is an arm of an If chain: taken when its condition holds (an Else arm has none) and those of the
// chain's earlier arms do not.
type modelArm struct {
	earlier []*modelCond
	cond    *modelCond
}

func (c *modelCond) eval() bool {
	switch c.kind {
	case condAnd:
		return c.left.eval() && c.right.eval()
	case condOr:
		return c.left.eval() || c.right.eval()
	case condNot:
		return !c.left.eval()
	}
	if !c.op.ran() {
		return false
	}
	count := c.op.count
	if c.op.one {
		count = min(count, 1)
	}
	switch c.kind {
	case condRowsEq:
		return count == c.n
	case condRowsGt:
		return count > c.n
	case condRowsGe:
		return count >= c.n
	case condRowsLt:
		return count < c.n
	case condRowsLe:
		return count <= c.n
	}
	return count > 0 && c.op.holds[c.col-1]
}

func (o *modelOp) ran() bool {
	for _, a := range o.arm {
		if a.cond != nil && !a.cond.eval() || slices.ContainsFunc(a.earlier, (*modelCond).eval) {
			return false
		}
	}
	return true
}

func (c *modelCond) use() {
	if c == nil {
		return
	}
	if c.kind == condColPred {
		c.op.used[c.col] = true
	}
	c.left.use()
	c.right.use()
}

func (c *modelCond) String() string {
	switch c.kind {
	case condAnd:
		return "(" + c.left.String() + " and " + c.right.String() + ")"
	case condOr:
		return "(" + c.left.String() + " or " + c.right.String() + ")"
	case condNot:
		return "not " + c.left.String()
	case condColPred:
		return fmt.Sprintf("op%d.col%d", c.op.index, c.col)
	}
	return fmt.Sprintf("op%d.rows[%d]%d", c.op.index, c.kind, c.n)
}

type modelPipeline struct {
	rng *rand.Rand
	ops []*modelOp
}

func (m *modelPipeline) queue(p *Pipeline, arm []modelArm) {
	o := &modelOp{index: len(m.ops), used: map[int]bool{}, arm: slices.Clone(arm)}
	key := func(d *QueryDescriptor) VariantKey { return MakeVariantKey(d.StmtID, 0, 0, 0) }
	args := []any{int64(7)}
	column := func(of func(*QueryDescriptor, string, ...any) PipelineCond, d *QueryDescriptor) func(int64) (PipelineCond, int) {
		return func(n int64) (PipelineCond, int) {
			c := of(d, markPred("score > ?"), n)
			return c, c.col
		}
	}
	switch m.rng.IntN(3) {
	case 0:
		f := QueueSlice[int64](p, modelMany.StmtID, modelMany, RenderInput{}, key(modelMany), nil, &args, nil, nil)
		o.column = column(f.CondOf, modelMany)
		o.rows = func(k condKind, n int64) PipelineCond {
			return map[condKind]func(int64) PipelineCond{condRowsEq: f.RowsEq, condRowsGt: f.RowsGt, condRowsGe: f.RowsGe, condRowsLt: f.RowsLt, condRowsLe: f.RowsLe}[k](n)
		}
	case 1:
		f := QueueRow[int64](p, modelOne.StmtID, modelOne, RenderInput{}, key(modelOne), nil, &args, nil, nil)
		o.one = true
		o.column = column(f.CondOf, modelOne)
		o.rows = func(k condKind, n int64) PipelineCond {
			return map[condKind]func(int64) PipelineCond{condRowsEq: f.RowsEq, condRowsGt: f.RowsGt, condRowsGe: f.RowsGe, condRowsLt: f.RowsLt, condRowsLe: f.RowsLe}[k](n)
		}
	default:
		f := p.QueueExec(modelExec.StmtID, modelExec, RenderInput{}, key(modelExec), nil, &args, nil)
		o.rows = func(k condKind, n int64) PipelineCond {
			return map[condKind]func(int64) PipelineCond{condRowsEq: f.RowsEq, condRowsGt: f.RowsGt, condRowsGe: f.RowsGe, condRowsLt: f.RowsLt, condRowsLe: f.RowsLe}[k](n)
		}
	}
	m.ops = append(m.ops, o)
}

func (m *modelPipeline) condition(depth int) (PipelineCond, *modelCond) {
	if depth > 0 && m.rng.IntN(2) == 0 {
		a, ma := m.condition(depth - 1)
		if m.rng.IntN(3) == 0 {
			return a.Not(), &modelCond{kind: condNot, left: ma}
		}
		b, mb := m.condition(depth - 1)
		if m.rng.IntN(2) == 0 {
			return a.And(b), &modelCond{kind: condAnd, left: ma, right: mb}
		}
		return a.Or(b), &modelCond{kind: condOr, left: ma, right: mb}
	}
	o := m.ops[m.rng.IntN(len(m.ops))]
	if o.column != nil && m.rng.IntN(2) == 0 {
		c, col := o.column(int64(m.rng.IntN(5)))
		o.cols = max(o.cols, col)
		return c, &modelCond{kind: condColPred, op: o, col: col}
	}
	kind := []condKind{condRowsEq, condRowsGt, condRowsGe, condRowsLt, condRowsLe}[m.rng.IntN(5)]
	n := int64(m.rng.IntN(4))
	return o.rows(kind, n), &modelCond{kind: kind, op: o, n: n}
}

// build queues a random run of statements and If chains on p, which is inside arm.
func (m *modelPipeline) build(p *Pipeline, arm []modelArm, depth int) {
	for range 1 + m.rng.IntN(3) {
		if len(m.ops) == 0 || depth == 0 || m.rng.IntN(2) == 0 {
			m.queue(p, arm)
			continue
		}
		var earlier []*modelCond
		var chain *IfChain[*Pipeline]
		arms := 1 + m.rng.IntN(3)
		for i := range arms {
			isElse := i > 0 && i == arms-1 && m.rng.IntN(2) == 0
			var cond PipelineCond
			var mc *modelCond
			if !isElse {
				cond, mc = m.condition(3)
				mc.use()
			}
			inner := append(slices.Clone(arm), modelArm{earlier: slices.Clone(earlier), cond: mc})
			// an arm queues at least one statement, so that its gates are there to check
			body := func(p *Pipeline) { m.queue(p, inner); m.build(p, inner, depth-1) }
			switch {
			case i == 0:
				chain = p.If(cond, body)
			case isElse:
				chain.Else(body)
			default:
				chain.ElseIf(cond, body)
			}
			if mc != nil {
				earlier = append(earlier, mc)
			}
		}
	}
}

var (
	conditionRecordRe = regexp.MustCompile(`^SET @sqlgen_([ce]\d+)=COALESCE\((.*),0\)$`)
	foldStartRe       = regexp.MustCompile(`^SET @sqlgen_w(\d+)=1$`)
	foldRe            = regexp.MustCompile(`\(@sqlgen_w(\d+):=@sqlgen_w(\d+) AND _sqlgen_op\._sqlgen_wc(\d+)\)`)
	mysqlVarRe        = regexp.MustCompile(`@sqlgen_\w+`)
	// MySQL's functions in the conditions, by their SQLite names
	toSQLite = strings.NewReplacer("IF(", "iif(", "LEAST(", "min(")
)

// evaluate runs the condition assignments of a rendered batch for the model's current outcome and returns,
// per operation, whether its gates are open.
func evaluate(t *testing.T, db *sql.Conn, m *modelPipeline, ops []PipelineOp) []bool {
	t.Helper()
	vars := map[string]int64{}
	open := make([]bool, len(ops))
	for i := range ops {
		op, o := &ops[i], m.ops[i]
		open[i] = true
		for _, g := range op.Input.BranchGates {
			v, assigned := vars["c"+strconv.Itoa(g.CondID)]
			if !assigned {
				t.Fatalf("op %d is gated on condition %d before the batch assigned it:\n%s", i, g.CondID, op.SQL)
			}
			open[i] = open[i] && (v == 1) == g.WantTrue
		}
		count := o.count
		if !open[i] {
			count = 0
		}
		vars["n"+strconv.Itoa(i)] = count
		var started, folded []int
		for _, f := range foldRe.FindAllStringSubmatch(op.SQL, -1) {
			col, _ := strconv.Atoi(f[1])
			if f[2] != f[1] || f[3] != f[1] {
				t.Fatalf("op %d folds column %s from %s and %s:\n%s", i, f[1], f[2], f[3], op.SQL)
			}
			folded = append(folded, col)
		}
		for _, stmt := range strings.Split(op.SQL, ";") {
			if s := foldStartRe.FindStringSubmatch(stmt); s != nil {
				col, _ := strconv.Atoi(s[1])
				started = append(started, col)
				vars["w"+s[1]] = 1
				if count > 0 && !o.holds[col-1] {
					vars["w"+s[1]] = 0
				}
				continue
			}
			record := conditionRecordRe.FindStringSubmatch(stmt)
			if record == nil {
				continue
			}
			var args []any
			for _, name := range mysqlVarRe.FindAllString(record[2], -1) {
				v, assigned := vars[strings.TrimPrefix(name, "@sqlgen_")]
				if !assigned {
					t.Fatalf("op %d reads %s before the batch assigned it:\n%s", i, name, op.SQL)
				}
				if !slices.ContainsFunc(args, func(a any) bool { return a.(sql.NamedArg).Name == name[1:] }) {
					args = append(args, sql.Named(name[1:], v))
				}
			}
			var value int64
			if err := db.QueryRowContext(context.Background(), "SELECT COALESCE("+toSQLite.Replace(record[2])+",0)", args...).Scan(&value); err != nil {
				t.Fatalf("op %d: %s: %v", i, stmt, err)
			}
			vars[record[1]] = value
		}
		var want []int
		for col := 1; col <= o.cols; col++ {
			if o.used[col] {
				want = append(want, col)
			}
		}
		if !slices.Equal(started, want) || !slices.Equal(folded, want) {
			t.Fatalf("op %d: columns reset %v, folded %v; the conditions read %v:\n%s", i, started, folded, want, op.SQL)
		}
	}
	return open
}

func TestPropertyMySQLConditionsFollowTheModel(t *testing.T) {
	t.Parallel()
	lite, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lite.Close() })
	conn, err := lite.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	flavor := &MySQLFlavor{Forwarding: true}
	var columns, gated int
	seeds := uint64(120)
	if raceReduced {
		seeds = 30 // one goroutine on one connection: the race detector has nothing to find in more
	}
	for seed := range seeds {
		m := &modelPipeline{rng: rand.New(rand.NewPCG(seed, 29))}
		p := NewPipeline(context.Background(), nil, NewStmtCache(), nil, false, EngineMySQL)
		m.build(p, nil, 2)
		if p.buildErr != nil {
			t.Fatalf("seed %d: %v", seed, p.buildErr)
		}
		p.syncOpsFromPtrs()
		if _, err := RenderMySQLBatch(p.ops, MySQLRenderOptions{Flavor: flavor}); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		for i := range p.ops {
			op := &p.ops[i]
			if n := estimateMySQLOpBytes(flavor, op, op.Args); len(op.SQL) > n {
				t.Fatalf("seed %d, op %d: estimate %d < %d bytes rendered", seed, i, n, len(op.SQL))
			}
			columns += len(m.ops[i].used)
			gated += len(op.Input.BranchGates)
		}
		for outcome := range 12 {
			for _, o := range m.ops {
				o.count = int64(m.rng.IntN(4))
				o.holds = make([]bool, o.cols)
				for c := range o.holds {
					o.holds[c] = m.rng.IntN(2) == 0
				}
			}
			open := evaluate(t, conn, m, p.ops)
			for i, o := range m.ops {
				if want := o.ran(); open[i] != want {
					t.Fatalf("seed %d, outcome %d: op %d gated open = %v, want %v; arms %v\n%s", seed, outcome, i, open[i], want, o.arm, p.ops[i].SQL)
				}
			}
		}
	}
	if least := int(seeds) * 5 / 6; columns < least || gated < least { // 100 of 120 seeds
		t.Fatalf("the pipelines generated read %d columns under %d gates: too few to mean anything", columns, gated)
	}
}

// A condition over very many columns of one statement still fits the size reserved for its operation. The
// predicates are as short as they come, so that what the batch adds per column is not hidden by their slack.
func TestMySQLEstimateCoversAConditionOverManyColumns(t *testing.T) {
	t.Parallel()
	p := NewPipeline(context.Background(), nil, NewStmtCache(), nil, false, EngineMySQL)
	args := []any{int64(1)}
	f := QueueSlice[int64](p, modelMany.StmtID, modelMany, RenderInput{}, MakeVariantKey(modelMany.StmtID, 0, 0, 0), nil, &args, nil, nil)
	conds := make([]PipelineCond, 1024)
	for i := range conds {
		conds[i] = f.CondOf(modelMany, "a")
	}
	for len(conds) > 1 { // balanced, so that both sides of every operator count
		for i := range len(conds) / 2 {
			conds[i] = conds[2*i].And(conds[2*i+1])
		}
		conds = conds[:len(conds)/2]
	}
	p.If(conds[0], func(p *Pipeline) {
		p.QueueExec(modelExec.StmtID, modelExec, RenderInput{}, MakeVariantKey(modelExec.StmtID, 0, 0, 0), nil, &args, nil)
	})
	p.syncOpsFromPtrs()
	flavor := &MySQLFlavor{Forwarding: true}
	if _, err := RenderMySQLBatch(p.ops, MySQLRenderOptions{Flavor: flavor}); err != nil {
		t.Fatal(err)
	}
	if n := estimateMySQLOpBytes(flavor, &p.ops[0], p.ops[0].Args); len(p.ops[0].SQL) > n {
		t.Fatalf("estimate %d < %d bytes rendered", n, len(p.ops[0].SQL))
	}
}

// The size reserved for a condition counts the column leaves it reads from the rows of the statement that
// evaluates it, not those another statement recorded, nor a column of no statement.
func TestPropertyCountOfOwnColumnLeaves(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(41, 43))
	op := &PipelineOp{}
	var build func(depth int) (*PipelineCond, int)
	build = func(depth int) (*PipelineCond, int) {
		if depth == 0 || rng.IntN(3) == 0 {
			switch rng.IntN(4) {
			case 0:
				return &PipelineCond{kind: condColPred, op: op, col: 1}, 1
			case 1:
				return &PipelineCond{kind: condColPred, op: op, col: 1, recorded: 3}, 0
			case 2:
				return &PipelineCond{kind: condColPred}, 0
			}
			return &PipelineCond{kind: condRowsGt, op: op}, 0
		}
		left, n := build(depth - 1)
		if rng.IntN(3) == 0 {
			return &PipelineCond{kind: condNot, left: left}, n
		}
		right, m := build(depth - 1)
		return &PipelineCond{kind: []condKind{condAnd, condOr}[rng.IntN(2)], left: left, right: right}, n + m
	}
	for range 2000 {
		if c, want := build(5); c.countColPred() != want {
			t.Fatalf("countColPred = %d, want %d: %+v", c.countColPred(), want, c)
		}
	}
}

// A column condition is read from the rows a SELECT returns. Over a statement with RETURNING, which also has a
// column list to put one in, the batch is not applicable, whether the statement evaluates the condition itself
// or only records its part of a compound one.
func TestMySQLColumnConditionOverReturningIsNotApplicable(t *testing.T) {
	t.Parallel()
	del := &QueryDescriptor{Name: "Take", StmtID: 204, StmtVerb: VerbDelete, HasReturning: true,
		Segments: []string{"DELETE FROM t WHERE a = ", " RETURNING id", ""}, Slots: []Slot{{Kind: SlotScalar}, {Kind: SlotColPreds}}}
	for name, with := range map[string]func(own PipelineCond, f *RowFuture[int64], later *ExecFuture) PipelineCond{
		"alone": func(own PipelineCond, _ *RowFuture[int64], _ *ExecFuture) PipelineCond { return own },
		"recorded for later": func(own PipelineCond, _ *RowFuture[int64], later *ExecFuture) PipelineCond {
			return later.Found().And(own)
		},
		"negated": func(own PipelineCond, _ *RowFuture[int64], _ *ExecFuture) PipelineCond { return own.Not() },
		"on the right": func(own PipelineCond, _ *RowFuture[int64], later *ExecFuture) PipelineCond {
			return later.NotFound().Or(own)
		},
		// the other operand renders: the refusal of the left one must not be lost
		"on the left": func(own PipelineCond, f *RowFuture[int64], _ *ExecFuture) PipelineCond { return own.Or(f.NotFound()) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := NewPipeline(context.Background(), nil, NewStmtCache(), nil, false, EngineMariaDB)
			args := []any{int64(1)}
			f := QueueRow[int64](p, del.StmtID, del, RenderInput{}, MakeVariantKey(del.StmtID, 0, 0, 0), nil, &args, nil, nil)
			own := f.CondOf(del, markPred("id > ?"), int64(0))
			later := p.QueueExec(modelExec.StmtID, modelExec, RenderInput{}, MakeVariantKey(modelExec.StmtID, 0, 0, 0), nil, &args, nil)
			p.If(with(own, f, later), func(p *Pipeline) {
				p.QueueExec(modelExec.StmtID, modelExec, RenderInput{}, MakeVariantKey(modelExec.StmtID, 0, 0, 0), nil, &args, nil)
			})
			if p.buildErr != nil {
				t.Fatal(p.buildErr)
			}
			p.syncOpsFromPtrs()
			_, err := RenderMySQLBatch(p.ops, MySQLRenderOptions{Flavor: &MySQLFlavor{Returning: true, Forwarding: true}})
			if !errors.Is(err, ErrWireNotApplicable) || !strings.Contains(err.Error(), "column condition") {
				t.Fatalf("err = %v, want the column condition to be not applicable", err)
			}
		})
	}
}

// A statement that reads LAST_INSERT_ID() itself is found however it spells it.
func TestPropertyContainsFoldIgnoresASCIICase(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(31, 37))
	const alphabet = "aAbB_zZ()@[`{ 1"
	word := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rng.IntN(len(alphabet))]
		}
		return string(b)
	}
	lower := func(s string) string { return strings.ToLower(s) } // the alphabet is ASCII
	found := 0
	for range 20000 {
		s, needle := word(rng.IntN(10)), lower(word(1+rng.IntN(3)))
		want := strings.Contains(lower(s), needle)
		if got := containsFold(s, needle); got != want {
			t.Fatalf("containsFold(%q, %q) = %v", s, needle, got)
		}
		if want {
			found++
		}
	}
	if found < 100 {
		t.Fatalf("only %d of the cases contain the needle", found)
	}
	for _, sql := range []string{"SELECT LAST_INSERT_ID()", "select Last_Insert_Id ()", "INSERT INTO t VALUES (last_insert_id())"} {
		if !descMentions(&QueryDescriptor{Segments: []string{sql}}, "last_insert_id", 0) {
			t.Errorf("%q does not mention last_insert_id", sql)
		}
	}
}
