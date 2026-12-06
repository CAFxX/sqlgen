package crosspkg_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
)

// A random pipeline of writes, reads, forwarded values, assertions, Aborts, If chains and Try blocks with and
// without alternatives, nested in one another, with the odd statement the database refuses, in each kind of
// transaction: what the database holds afterwards, what every future, block and chain reports, is what a model
// that copies the data at every block says.

type nodeKind int

const (
	nodeWrite   nodeKind = iota // SetGrp of a value; refused by the database when negative
	nodeForward                 // SetGrp of the value an earlier read forwards
	nodeRead                    // GetGrp
	nodeAbort
	nodeIf
	nodeTry
	nodeKinds
)

type node struct {
	kind   nodeKind
	id     int
	item   int64 // 1 to 3 exist, 4 does not
	val    int64
	assert bool  // AssertRows(1)
	source *node // of a forward
	cond   *cond // of an If
	body   []*node
	alt    []*node
	hasAlt bool
	out    [2]refs // of a Try: what its body and its alternative produced, usable on its outcome
	abort  error
}

type condKind int

const (
	condFound condKind = iota
	condNotFound
	condCommitted
	condRolledBack
	condAnd
	condOr
	condNot
)

type cond struct {
	kind condKind
	of   *node
	l, r *cond
}

// refs is what code at some place of a program can refer to.
type refs struct {
	ops     []*node // for conditions
	forward []*node // reads whose value can be forwarded
	tries   []*node // for conditions on their outcome
}

func (r refs) clone() refs {
	return refs{slices.Clone(r.ops), slices.Clone(r.forward), slices.Clone(r.tries)}
}

func (r *refs) add(o refs) {
	r.ops, r.forward, r.tries = append(r.ops, o.ops...), append(r.forward, o.forward...), append(r.tries, o.tries...)
}

// outOfArm is what code outside an If arm can still refer to of r, produced inside it: no value can be
// forwarded out, also not through the outcome of a block of the arm.
func (r refs) outOfArm() refs {
	for _, t := range r.tries {
		t.out = [2]refs{t.out[0].outOfArm(), t.out[1].outOfArm()}
	}
	return refs{ops: r.ops, tries: r.tries}
}

type programGen struct {
	r   *rand.Rand
	ids int
}

// block generates the steps of one closure, which sees visible, and returns them with what they produced.
func (g *programGen) block(depth int, visible refs) (steps []*node, produced refs) {
	visible = visible.clone()
	for range 1 + g.r.IntN(4) {
		g.ids++
		n := &node{kind: nodeKind(g.r.IntN(int(nodeKinds))), id: g.ids, item: 1 + g.r.Int64N(4), val: g.r.Int64N(100), assert: g.r.IntN(3) == 0}
		if depth == 3 && (n.kind == nodeIf || n.kind == nodeTry) {
			n.kind = nodeRead
		}
		if n.kind == nodeForward && len(visible.forward) == 0 {
			n.kind = nodeRead
		}
		if n.kind == nodeIf && len(visible.ops)+len(visible.tries) == 0 {
			n.kind = nodeTry
		}
		if n.kind == nodeAbort && g.r.IntN(2) == 0 {
			n.kind = nodeWrite
		}
		var out refs
		switch n.kind {
		case nodeWrite:
			if g.r.IntN(25) == 0 {
				n.val = -1
			}
			out.ops = []*node{n}
		case nodeForward:
			n.source = visible.forward[g.r.IntN(len(visible.forward))]
			out.ops = []*node{n}
		case nodeRead:
			out.ops, out.forward = []*node{n}, []*node{n}
		case nodeAbort:
			n.abort = fmt.Errorf("abort %d", n.id)
		case nodeIf:
			var unlocked [2]refs
			n.cond, unlocked = g.cond(visible)
			var p [2]refs
			arm := visible.clone()
			arm.add(unlocked[0])
			n.body, p[0] = g.block(depth+1, arm)
			if n.hasAlt = g.r.IntN(2) == 0; n.hasAlt {
				arm = visible.clone()
				arm.add(unlocked[1])
				n.alt, p[1] = g.block(depth+1, arm)
			}
			for _, a := range p {
				out.add(a.outOfArm())
			}
		case nodeTry:
			n.body, n.out[0] = g.block(depth+1, visible)
			if n.hasAlt = g.r.IntN(2) == 0; n.hasAlt {
				n.alt, n.out[1] = g.block(depth+1, visible)
			}
			out.tries = []*node{n}
		}
		steps = append(steps, n)
		visible.add(out)
		produced.add(out)
	}
	return steps, produced
}

// cond generates a condition over what is visible, with what the arm it guards, and the Else arm, can refer
// to besides: what a block whose outcome the condition asserts produced.
func (g *programGen) cond(visible refs) (*cond, [2]refs) {
	var unlocked [2]refs
	leaf := func() *cond {
		if n := len(visible.ops) + len(visible.tries); g.r.IntN(n) < len(visible.ops) {
			return &cond{kind: condKind(g.r.IntN(2)), of: visible.ops[g.r.IntN(len(visible.ops))]}
		}
		return &cond{kind: condCommitted + condKind(g.r.IntN(2)), of: visible.tries[g.r.IntN(len(visible.tries))]}
	}
	c := leaf()
	if c.kind != condCommitted && c.kind != condRolledBack {
		switch g.r.IntN(4) {
		case 0:
			return &cond{kind: condAnd, l: c, r: leaf()}, unlocked
		case 1:
			return &cond{kind: condOr, l: c, r: leaf()}, unlocked
		case 2:
			return &cond{kind: condNot, l: c}, unlocked
		}
		return c, unlocked
	}
	says := c.of.out[c.kind-condCommitted]
	switch g.r.IntN(5) {
	case 0: // both hold in the arm
		unlocked[0] = says
		return &cond{kind: condAnd, l: leaf(), r: c}, unlocked
	case 1: // neither holds in the Else arm, so the outcome asserted does
		unlocked[1] = says
		return &cond{kind: condOr, l: &cond{kind: condNot, l: c}, r: leaf()}, unlocked
	case 2:
		unlocked[1] = says
		return &cond{kind: condNot, l: c}, unlocked
	case 3:
		unlocked[0] = says
		return &cond{kind: condNot, l: &cond{kind: condNot, l: c}}, unlocked
	}
	unlocked[0] = says
	return c, unlocked
}

func describeNodes(steps []*node) string {
	var b strings.Builder
	for _, n := range steps {
		switch n.kind {
		case nodeWrite:
			fmt.Fprintf(&b, "w%d(%d=%d)", n.id, n.item, n.val)
		case nodeForward:
			fmt.Fprintf(&b, "f%d(%d=r%d)", n.id, n.item, n.source.id)
		case nodeRead:
			fmt.Fprintf(&b, "r%d(%d)", n.id, n.item)
		case nodeAbort:
			fmt.Fprintf(&b, "abort%d", n.id)
		case nodeIf:
			fmt.Fprintf(&b, "if%d %s {%s}", n.id, n.cond, describeNodes(n.body))
		case nodeTry:
			fmt.Fprintf(&b, "try%d {%s}", n.id, describeNodes(n.body))
		}
		if n.assert && n.kind <= nodeRead {
			b.WriteByte('!')
		}
		if n.hasAlt {
			fmt.Fprintf(&b, " else {%s}", describeNodes(n.alt))
		}
		b.WriteString("; ")
	}
	return b.String()
}

func (c *cond) String() string {
	switch c.kind {
	case condAnd:
		return "(" + c.l.String() + " && " + c.r.String() + ")"
	case condOr:
		return "(" + c.l.String() + " || " + c.r.String() + ")"
	case condNot:
		return "!" + c.l.String()
	}
	return [...]string{"found", "notFound", "committed", "rolledBack"}[c.kind] + strconv.Itoa(c.of.id)
}

// The model: grps[i] is the group of item i.
type grps [5]int64

type ran struct {
	found bool
	val   int64 // read
}

type model struct {
	data    grps
	ops     map[int]ran   // the operations that ran, by id
	outcome map[int]error // of the blocks that ran: nil committed, else the cause
	arms    map[int]int   // of the If chains that ran: the arm taken, -1 none
}

type failure struct {
	at      *node // the step that failed
	verdict error // what a block catches, as matches looks for it; nil: the database refused the step
	inBlock bool  // it went through the body of a block
}

// unresolved and unmet are the verdicts sqlgen reaches on the step they label: a forwarded value its producer did
// not yield, and a failed assertion.
type (
	unresolved string
	unmet      string
)

func (l unresolved) Error() string { return "the argument of step " + string(l) + " is unresolved" }
func (l unmet) Error() string      { return "the assertion of step " + string(l) + " failed" }

func (m *model) holds(c *cond) bool {
	switch c.kind {
	case condAnd:
		return m.holds(c.l) && m.holds(c.r)
	case condOr:
		return m.holds(c.l) || m.holds(c.r)
	case condNot:
		return !m.holds(c.l)
	case condFound, condNotFound:
		r, ok := m.ops[c.of.id]
		return ok && r.found == (c.kind == condFound)
	}
	cause, ok := m.outcome[c.of.id]
	return ok && (cause == nil) == (c.kind == condCommitted)
}

func (m *model) run(steps []*node) *failure {
	for _, n := range steps {
		exists := n.item <= 3
		switch n.kind {
		case nodeWrite, nodeForward:
			val := n.val
			if n.kind == nodeForward {
				src := m.ops[n.source.id]
				if !src.found {
					return &failure{at: n, verdict: unresolved(strconv.Itoa(n.id))}
				}
				val = src.val
			}
			if exists && val < 0 {
				return &failure{at: n}
			}
			if exists {
				m.data[n.item] = val
			}
			m.ops[n.id] = ran{found: exists}
		case nodeRead:
			r := ran{found: exists}
			if exists {
				r.val = m.data[n.item]
			}
			m.ops[n.id] = r
		case nodeAbort:
			return &failure{at: n, verdict: n.abort}
		case nodeIf:
			arm, steps := -1, []*node(nil)
			if m.holds(n.cond) {
				arm, steps = 0, n.body
			} else if n.hasAlt {
				arm, steps = 1, n.alt
			}
			m.arms[n.id] = arm
			if f := m.run(steps); f != nil {
				return f
			}
		case nodeTry:
			before := m.data
			f := m.run(n.body)
			switch {
			case f == nil:
				m.outcome[n.id] = nil
			case f.verdict == nil:
				f.inBlock = true
				return f
			default:
				m.data = before
				m.outcome[n.id] = f.verdict
				if f := m.run(n.alt); f != nil {
					return f
				}
			}
		}
		if (n.kind == nodeWrite || n.kind == nodeForward || n.kind == nodeRead) && n.assert && !exists {
			return &failure{at: n, verdict: unmet(strconv.Itoa(n.id))}
		}
	}
	return nil
}

// matches reports whether err is the verdict a model reached, an Abort's error or one of sqlgen's.
func matches(err, verdict error) bool {
	switch v := verdict.(type) {
	case unresolved:
		var ge *runtime.ArgError
		return errors.As(err, &ge) && ge.Label == string(v)
	case unmet:
		var ae *runtime.AssertionError
		return errors.As(err, &ae) && ae.Label == string(v)
	}
	return errors.Is(err, verdict)
}

// queued is what queuing a program leaves to look at.
type queued struct {
	exec  map[int]*runtime.ExecFuture
	read  map[int]*runtime.RowFuture[int64]
	tries map[int]*runtime.Try[*a.Pipeline]
	ifs   map[int]*runtime.IfChain[*a.Pipeline]
}

func (q *queued) cond(c *cond) runtime.PipelineCond {
	switch c.kind {
	case condAnd:
		return q.cond(c.l).And(q.cond(c.r))
	case condOr:
		return q.cond(c.l).Or(q.cond(c.r))
	case condNot:
		return q.cond(c.l).Not()
	case condCommitted:
		return q.tries[c.of.id].Committed()
	case condRolledBack:
		return q.tries[c.of.id].RolledBack()
	}
	if f, ok := q.read[c.of.id]; ok {
		if c.kind == condFound {
			return f.Found()
		}
		return f.NotFound()
	}
	if c.kind == condFound {
		return q.exec[c.of.id].Found()
	}
	return q.exec[c.of.id].NotFound()
}

func (q *queued) queue(p *a.Pipeline, steps []*node) {
	for _, n := range steps {
		label := strconv.Itoa(n.id)
		switch n.kind {
		case nodeWrite, nodeForward:
			val := runtime.Val(n.val)
			if n.kind == nodeForward {
				val = q.read[n.source.id].Arg()
			}
			f := p.SetGrp(val, n.item).Label(label)
			if n.assert {
				f.AssertRows(1)
			}
			q.exec[n.id] = f
		case nodeRead:
			f := p.GetGrp(n.item).Label(label)
			if n.assert {
				f.AssertFound()
			}
			q.read[n.id] = f
		case nodeAbort:
			p.Abort(n.abort)
		case nodeIf:
			c := p.If(q.cond(n.cond), func(p *a.Pipeline) { q.queue(p, n.body) })
			if n.hasAlt {
				c.Else(func(p *a.Pipeline) { q.queue(p, n.alt) })
			}
			q.ifs[n.id] = c
		case nodeTry:
			t := p.Try(func(p *a.Pipeline) { q.queue(p, n.body) })
			if n.hasAlt {
				t.Else(func(p *a.Pipeline) { q.queue(p, n.alt) })
			}
			q.tries[n.id] = t.Label(label)
		}
	}
}

// check compares what the futures, blocks and chains of steps report with the model; executed says whether
// the closure the steps are in ran, undone is the error of the innermost block around that was rolled back.
func (q *queued) check(t testing.TB, program string, m *model, steps []*node, executed bool, undone error) {
	t.Helper()
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("%s: %s", program, fmt.Sprintf(format, args...))
	}
	// want checks err, what something reports that has no failure of its own: the block around that was rolled
	// back, or that it did not run.
	want := func(what string, n *node, ranIt bool, err error) {
		t.Helper()
		switch {
		case undone != nil:
			if err != undone {
				fail("%s %d: %v, want the error of the block around it, %v", what, n.id, err, undone)
			}
		case !ranIt:
			if !errors.Is(err, runtime.ErrBranchNotTaken) {
				fail("%s %d: %v, want ErrBranchNotTaken", what, n.id, err)
			}
		case err != nil:
			fail("%s %d: %v", what, n.id, err)
		}
	}
	for _, n := range steps {
		r, did := m.ops[n.id]
		did = did && executed
		switch n.kind {
		case nodeWrite, nodeForward:
			got, err := q.exec[n.id].RowsAffected()
			want("write", n, did, err)
			if err == nil && (got == 1) != r.found {
				fail("write %d affected %d rows", n.id, got)
			}
		case nodeRead:
			got, err := q.read[n.id].Get()
			if undone == nil && did && !r.found {
				if !errors.Is(err, sql.ErrNoRows) {
					fail("read %d: %v, want no rows", n.id, err)
				}
				continue
			}
			want("read", n, did, err)
			if err == nil && got != r.val {
				fail("read %d = %d, want %d", n.id, got, r.val)
			}
		case nodeIf:
			arm, did := m.arms[n.id]
			did = did && executed
			stands := did && undone == nil // of a chain in a block that was rolled back, no arm counts as taken
			chain := q.ifs[n.id]
			arms := 1
			if n.hasAlt {
				arms = 2
			}
			for i := range arms {
				if chain.Taken(i) != (stands && arm == i) {
					fail("if %d: Taken(%d) = %v, stands %v arm %d", n.id, i, chain.Taken(i), stands, arm)
				}
			}
			if chain.Skipped() == stands {
				fail("if %d: Skipped = %v", n.id, chain.Skipped())
			}
			q.check(t, program, m, n.body, did && arm == 0, undone)
			q.check(t, program, m, n.alt, did && arm == 1, undone)
		case nodeTry:
			cause, did := m.outcome[n.id]
			did = did && executed
			err := q.tries[n.id].Err()
			inBody, inAlt := undone, undone
			if did && cause != nil {
				var rb *runtime.RolledBackError
				if !errors.As(err, &rb) || !errors.Is(err, runtime.ErrRolledBack) || rb.Label != strconv.Itoa(n.id) || !matches(err, cause) {
					fail("try %d: %v, want rolled back for %v", n.id, err, cause)
				}
				inBody = err
			} else {
				want("try", n, did, err)
			}
			q.check(t, program, m, n.body, did, inBody)
			q.check(t, program, m, n.alt, did && cause != nil, inAlt)
		}
	}
}

var pipelineKinds = []string{"PipelineTx", "Flush", "Run", "Run nested", "PipelineTx nested", "Flush joined"}

func TestTryProgramsMatchAModel(t *testing.T) {
	t.Parallel()
	programs := 250 // per shard
	if raceReduced {
		programs = 20 // a program runs on one goroutine: more of them show the race detector nothing new
	}
	var failed, caught, refused atomic.Int64
	t.Cleanup(func() {
		if !t.Failed() && (failed.Load() == 0 || caught.Load() == 0 || refused.Load() == 0) {
			t.Errorf("the programs are too tame: %d failed pipelines, %d rolled-back blocks, %d refused statements", failed.Load(), caught.Load(), refused.Load())
		}
	})
	for _, kind := range pipelineKinds {
		for shard := range 4 {
			t.Run(fmt.Sprint(kind, " ", shard), func(t *testing.T) {
				t.Parallel()
				db := openDB(t)
				if _, err := db.Exec(`CREATE TRIGGER refuse BEFORE UPDATE ON items WHEN new.grp < 0
					BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
					t.Fatal(err)
				}
				q := a.New(db)
				defer q.Close()
				handle := runtime.Open(db)
				defer handle.Close()
				for program := range programs {
					g := &programGen{r: rand.New(rand.NewPCG(uint64(shard), uint64(program)))}
					steps, _ := g.block(0, refs{})
					name := fmt.Sprintf("%s %d/%d: %s", kind, shard, program, describeNodes(steps))
					initial := grps{1: 1, 2: 2, 3: 3}
					if _, err := db.Exec("UPDATE items SET grp = id"); err != nil {
						t.Fatal(err)
					}
					m := &model{data: initial, ops: map[int]ran{}, outcome: map[int]error{}, arms: map[int]int{}}
					f := m.run(steps)
					got := &queued{map[int]*runtime.ExecFuture{}, map[int]*runtime.RowFuture[int64]{}, map[int]*runtime.Try[*a.Pipeline]{}, map[int]*runtime.IfChain[*a.Pipeline]{}}
					build := func(p *a.Pipeline) error { got.queue(p, steps); return nil }

					outcome := runTryProgram(t, kind, db, q, handle, build)
					want := m.data
					if f != nil {
						failed.Add(1)
						want = initial
						switch {
						case outcome.err == nil:
							t.Fatalf("%s: succeeded, want step %d to fail it", name, f.at.id)
						case f.verdict != nil && !matches(outcome.err, f.verdict):
							t.Fatalf("%s: %v, want the failure of step %d", name, outcome.err, f.at.id)
						case f.verdict == nil:
							refused.Add(1)
							if !strings.Contains(outcome.err.Error(), "refused") || errors.Is(outcome.err, runtime.ErrRolledBack) {
								t.Fatalf("%s: %v, want the database's refusal", name, outcome.err)
							}
						}
						if kind == "Flush joined" {
							// The transaction is the caller's: it stays usable and keeps what ran, except after a failure
							// that no block catches, in a block: sqlgen refuses it then.
							usable := f.verdict != nil || !f.inBlock
							if usable {
								want = m.data
							}
							if outcome.usable != usable {
								t.Fatalf("%s: the joined transaction is usable: %v", name, outcome.usable)
							}
						}
						for _, tr := range got.tries {
							if err := tr.Err(); err != outcome.err {
								t.Fatalf("%s: a block of a failed pipeline reports %v, want %v", name, err, outcome.err)
							}
						}
						reports := map[int]error{} // what the futures of the failed pipeline report
						for id, fut := range got.exec {
							_, reports[id] = fut.RowsAffected()
						}
						for id, fut := range got.read {
							_, reports[id] = fut.Get()
						}
						for id, err := range reports {
							// the pipeline's error, which is also that of the step that failed it
							if err != outcome.err {
								t.Fatalf("%s: step %d of a failed pipeline reports %v, want %v", name, id, err, outcome.err)
							}
						}
					} else {
						if outcome.err != nil {
							t.Fatalf("%s: %v", name, outcome.err)
						}
						if kind == "Flush joined" && !outcome.usable {
							t.Fatalf("%s: the joined transaction is not usable after a successful pipeline", name)
						}
						for _, cause := range m.outcome {
							if cause != nil {
								caught.Add(1)
							}
						}
						got.check(t, name, m, steps, true, nil)
					}
					var held grps
					rows, err := db.Query("SELECT id, grp FROM items")
					if err != nil {
						t.Fatal(err)
					}
					for rows.Next() {
						var id, grp int64
						if err := rows.Scan(&id, &grp); err != nil {
							t.Fatal(err)
						}
						held[id] = grp
					}
					if err := errors.Join(rows.Err(), rows.Close()); err != nil {
						t.Fatal(err)
					}
					if held != want {
						t.Fatalf("%s: the database holds %v, want %v", name, held, want)
					}
				}
			})
		}
	}
}

type tryOutcome struct {
	err    error // of the pipeline
	usable bool  // of a joined transaction after the pipeline
}

// runTryProgram runs the pipeline build queues in a transaction of kind, which is committed, a failed pipeline
// notwithstanding where that is the caller's to decide.
func runTryProgram(t *testing.T, kind string, db *sql.DB, q *a.Queries, handle *runtime.DB, build func(*a.Pipeline) error) (o tryOutcome) {
	t.Helper()
	ctx := context.Background()
	run := func(tx *runtime.Tx) error {
		return tx.Run(ctx, func(p *runtime.Pipeline) { _ = build(a.WrapPipeline(p)) })
	}
	var err error
	switch kind {
	case "PipelineTx":
		o.err = q.PipelineTx(ctx, nil, build)
	case "Flush":
		p := q.Pipeline(ctx)
		_ = build(p)
		o.err = p.Flush()
	case "Run":
		err = handle.InTx(ctx, func(tx *runtime.Tx) error {
			o.err = run(tx)
			return nil
		})
	case "Run nested":
		err = handle.InTx(ctx, func(tx *runtime.Tx) error {
			o.err = tx.InTx(ctx, run)
			return nil // the nested transaction took its failure with it
		})
	case "PipelineTx nested":
		err = q.InTx(ctx, nil, func(tq *a.Queries) error {
			o.err = tq.PipelineTx(ctx, nil, build)
			return nil
		})
	case "Flush joined":
		tx, berr := db.Begin()
		if berr != nil {
			t.Fatal(berr)
		}
		view := q.WithTx(tx)
		defer view.Close()
		p := view.Pipeline(ctx)
		_ = build(p)
		o.err = p.Flush()
		probe := view.Pipeline(ctx)
		probe.GetGrp(1)
		perr := probe.Flush()
		if o.usable = perr == nil; !o.usable && !errors.Is(perr, runtime.ErrTxRollbackOnly) {
			t.Fatal(perr)
		}
		if o.usable {
			err = tx.Commit()
		} else {
			err = tx.Rollback()
		}
	}
	if kind == "Run" && o.err != nil { // a failed Run dooms the transaction InTx manages
		if !errors.Is(err, runtime.ErrTxRollbackOnly) {
			t.Fatalf("InTx after a failed Run: %v", err)
		}
		return o
	}
	if err != nil {
		t.Fatalf("the transaction around the pipeline: %v (the pipeline: %v)", err, o.err)
	}
	return o
}
