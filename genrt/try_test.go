package genrt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	stdruntime "runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

// Try blocks: what can be queued around them, what the sequential executor sends for them, and what their
// futures and outcomes report. What a block does to the data, however programs of them are nested, is the model
// test of package crosspkg; the engines' behaviour is in the integration module.

func same(h *Pipeline) *Pipeline { return h }

// elseDesc is a statement the log of a logDriver tells apart from stepDesc, for what an Else queues.
var elseDesc = &QueryDescriptor{StmtID: 8, StmtVerb: VerbUpdate, StaticSQL: "UPDATE items SET score = 2", Segments: []string{"UPDATE items SET score = 2"}, engine: EnginePostgres}

func queueElse(p *Pipeline) *ExecFuture {
	return p.QueueExec(8, elseDesc, RenderInput{}, MakeVariantKey(8, 0, 0, 0), nil, nil, nil)
}

func try(p *Pipeline, fn func(*Pipeline)) *Try[*Pipeline] { return QueueTry(p, fn, same) }

func ifThen(p *Pipeline, c PipelineCond, fn func(*Pipeline)) *IfChain[*Pipeline] {
	return If(p, c, fn, same)
}

func TestTryQueueTimeRules(t *testing.T) {
	t.Parallel()
	db := fwdSQLite(t)
	cache := NewStmtCache()
	t.Cleanup(func() { _ = cache.Close() })
	order := func(p *Pipeline) *RowFuture[int64] { return qRow(p, fwdInsertOrder, "alice") }
	use := func(p *Pipeline, a Arg[int64]) { fwdExec(p, fwdInsertLine, bound(p, a), "x", int64(1)) }
	plain := func(p *Pipeline) { fwdExec(p, fwdInsertLine, int64(0), "x", int64(1)) }
	// produced queues a block, or a block with an Else, and returns it with a row of its body and of its Else.
	produced := func(p *Pipeline) (t *Try[*Pipeline], body, alt *RowFuture[int64]) {
		t = try(p, func(p *Pipeline) { body = order(p) }).Else(func(p *Pipeline) { alt = order(p) })
		return t, body, alt
	}
	guarded := func(cond func(t *Try[*Pipeline], some PipelineCond) PipelineCond, ofElse, inElseArm bool) func(*Pipeline) {
		return func(p *Pipeline) {
			before := order(p)
			t, body, alt := produced(p)
			f := body
			if ofElse {
				f = alt
			}
			arm := func(p *Pipeline) {
				use(p, f.Arg())
				ifThen(p, f.Found(), plain)
			}
			if inElseArm {
				ifThen(p, cond(t, before.Found()), plain).Else(arm)
			} else {
				ifThen(p, cond(t, before.Found()), arm)
			}
		}
	}
	committed := func(t *Try[*Pipeline], _ PipelineCond) PipelineCond { return t.Committed() }
	rolledBack := func(t *Try[*Pipeline], _ PipelineCond) PipelineCond { return t.RolledBack() }
	const needCommitted, needRolledBack = "use it only in an If arm on its Committed()", "use it only in an If arm on its RolledBack()"
	var other *Try[*Pipeline]
	try(NewPipeline(context.Background(), db, cache, nil, false, EngineSQLite), nil).Label("elsewhere")
	other = try(NewPipeline(context.Background(), db, cache, nil, false, EngineSQLite), nil)

	cases := []struct {
		name  string
		build func(p *Pipeline)
		want  string // in the build error; "" when the pipeline runs
	}{
		{"values from before, inside the body and the Else", func(p *Pipeline) {
			o := order(p)
			try(p, func(p *Pipeline) { use(p, o.Arg()); ifThen(p, o.Found(), plain) }).
				Else(func(p *Pipeline) { use(p, o.Arg()) })
		}, ""},
		{"values inside the block that produced them", func(p *Pipeline) {
			try(p, func(p *Pipeline) {
				o := order(p)
				try(p, func(p *Pipeline) { use(p, o.Arg()) })
				ifThen(p, o.Found(), func(p *Pipeline) { use(p, o.Arg()) })
			}).Else(func(p *Pipeline) { o := order(p); use(p, o.Arg()) })
		}, ""},
		{"a value of a body, outside it", func(p *Pipeline) {
			var f *RowFuture[int64]
			try(p, func(p *Pipeline) { f = order(p) }).Label("reserve")
			use(p, f.Arg())
		}, `forwards the value of statement "InsertOrder", operation 0, queued in Try block 0 ("reserve"): outside it, ` + needCommitted},
		{"a condition over an operation of a body, outside it", func(p *Pipeline) {
			_, body, _ := produced(p)
			ifThen(p, body.Found(), plain)
		}, needCommitted},
		{"a value of an Else, outside it", func(p *Pipeline) {
			_, _, alt := produced(p)
			use(p, alt.Arg())
		}, "queued in the Else of Try block 0: outside it, " + needRolledBack},
		{"a value of a body, in its Else", func(p *Pipeline) {
			var f *RowFuture[int64]
			try(p, func(p *Pipeline) { f = order(p) }).Else(func(p *Pipeline) { use(p, f.Arg()) })
		}, needCommitted},
		{"under Committed", guarded(committed, false, false), ""},
		{"under RolledBack", guarded(rolledBack, false, false), needCommitted},
		{"of the Else, under RolledBack", guarded(rolledBack, true, false), ""},
		{"of the Else, under Committed", guarded(committed, true, false), needRolledBack},
		{"under Not RolledBack", guarded(func(t *Try[*Pipeline], _ PipelineCond) PipelineCond { return t.RolledBack().Not() }, false, false),
			needCommitted}, // it holds for a block that did not run, too
		{"under Not Not Committed", guarded(func(t *Try[*Pipeline], _ PipelineCond) PipelineCond { return t.Committed().Not().Not() }, false, false), ""},
		{"under And", guarded(func(t *Try[*Pipeline], some PipelineCond) PipelineCond { return some.And(t.Committed()) }, false, false), ""},
		{"under Or", guarded(func(t *Try[*Pipeline], some PipelineCond) PipelineCond { return t.Committed().Or(some) }, false, false), needCommitted},
		{"under Or of two that say it", guarded(func(t *Try[*Pipeline], some PipelineCond) PipelineCond {
			return t.Committed().Or(t.Committed().And(some))
		}, false, false), ""},
		{"in the Else arm of Not Committed", guarded(func(t *Try[*Pipeline], _ PipelineCond) PipelineCond { return t.Committed().Not() }, false, true), ""},
		{"in the Else arm of Not Committed Or", guarded(func(t *Try[*Pipeline], some PipelineCond) PipelineCond {
			return some.Or(t.Committed().Not())
		}, false, true), ""},
		{"in the Else arm of Not Committed And", guarded(func(t *Try[*Pipeline], some PipelineCond) PipelineCond {
			return some.And(t.Committed().Not())
		}, false, true), needCommitted},
		{"in the Else arm of Committed", guarded(committed, false, true), needCommitted},
		{"in a later arm of a chain whose earlier arm is on Not Committed", func(p *Pipeline) {
			t, body, _ := produced(p)
			ifThen(p, t.Committed().Not(), plain).ElseIf(body.Found(), plain)
		}, ""},
		{"the outcome inside its block", func(p *Pipeline) {
			t := try(p, nil)
			t.Else(func(p *Pipeline) { ifThen(p, t.Committed(), plain) })
		}, "the condition is over the outcome of Try block 0, which is not known inside the block or its Else"},
		{"the outcome of a nested block, outside the one around it", func(p *Pipeline) {
			var inner *Try[*Pipeline]
			try(p, func(p *Pipeline) { inner = try(p, nil) }).Label("outer")
			ifThen(p, inner.RolledBack(), plain)
		}, `the condition is over the outcome of Try block 1, queued in Try block 0 ("outer"): outside it, ` + needCommitted},
		{"the outcome of a nested block, where the one around it committed", func(p *Pipeline) {
			var inner *Try[*Pipeline]
			var f *RowFuture[int64]
			outer := try(p, func(p *Pipeline) { inner = try(p, func(p *Pipeline) { f = order(p) }) })
			ifThen(p, outer.Committed(), func(p *Pipeline) {
				ifThen(p, inner.Committed(), func(p *Pipeline) { use(p, f.Arg()) })
			})
		}, ""},
		{"a value two blocks down, with one of them asserted", func(p *Pipeline) {
			var f *RowFuture[int64]
			outer := try(p, func(p *Pipeline) { try(p, func(p *Pipeline) { f = order(p) }) })
			ifThen(p, outer.Committed(), func(p *Pipeline) { use(p, f.Arg()) })
		}, "queued in Try block 1: outside it, " + needCommitted},
		{"the outcome of a block of another pipeline", func(p *Pipeline) { ifThen(p, other.Committed(), plain) },
			"the condition is over a Try block of another pipeline"},
		{"Else twice", func(p *Pipeline) { try(p, nil).Else(nil).Else(nil) }, "Else was called twice on a Try block"},
		{"Else behind an operation", func(p *Pipeline) {
			t := try(p, nil)
			plain(p)
			t.Else(plain)
		}, "Else must directly follow its Try"},
		{"Else behind an If", func(p *Pipeline) {
			f := order(p)
			t := try(p, nil)
			ifThen(p, f.Found(), nil)
			t.Else(plain)
		}, "Else must directly follow its Try"},
		{"Else behind another Try", func(p *Pipeline) {
			t := try(p, nil)
			try(p, nil)
			t.Else(plain)
		}, "Else must directly follow its Try"},
		{"Else on another handle", func(p *Pipeline) {
			t := try(p, nil)
			ifThen(p, order(p).Found(), func(*Pipeline) { t.Else(plain) })
		}, "Else"},
		{"ElseIf behind a Try", func(p *Pipeline) {
			c := ifThen(p, order(p).Found(), nil)
			try(p, nil)
			c.Else(plain)
		}, "must directly follow"},
		{"Else behind another If chain that queued nothing", func(p *Pipeline) { // the chain itself is what came in between
			f := order(p)
			c := ifThen(p, f.Found(), nil)
			ifThen(p, f.Found(), nil)
			c.Else(plain)
		}, "must directly follow"},
		{"the pipeline's own handle inside the body", func(p *Pipeline) { try(p, func(*Pipeline) { plain(p) }) },
			"while the closure of a Try block is running"},
		{"the pipeline's own handle inside the Else", func(p *Pipeline) { try(p, nil).Else(func(*Pipeline) { try(p, nil) }) },
			"while the closure of the Else of a Try block is running"},
		{"the handle of a body that returned", func(p *Pipeline) {
			var in *Pipeline
			try(p, func(h *Pipeline) { in = h })
			plain(in)
		}, "on the handle of a Try block whose closure has returned"},
		{"a panic an arm recovers", func(p *Pipeline) {
			ifThen(p, order(p).Found(), func(p *Pipeline) {
				defer func() { _ = recover() }()
				try(p, func(*Pipeline) { panic("in the body") })
			})
		}, "did not return"},
		{"a panic of an Else", func(p *Pipeline) {
			defer func() { _ = recover() }()
			try(p, nil).Else(func(*Pipeline) { panic("in the Else") })
		}, "while its closure is running"}, // the pipeline is still in the closure's scope, as after an arm's
		{"as deep as may be", func(p *Pipeline) { nestTries(p, maxNesting, plain) }, ""},
		{"too deep", func(p *Pipeline) {
			nestTries(p, maxNesting+1, func(*Pipeline) { panic("the function of a block that is too deep ran") })
		}, "the recursion does not end"},
		{"a recursion that does not end", func(p *Pipeline) {
			var recurse func(*Pipeline)
			recurse = func(p *Pipeline) { try(p, nil).Else(recurse) }
			recurse(p)
		}, "the recursion does not end"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := NewPipeline(context.Background(), db, cache, nil, false, EngineSQLite)
			c.build(p)
			err := p.Flush()
			switch {
			case c.want == "" && err != nil:
				t.Fatal(err)
			case c.want != "" && (!errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), c.want)):
				t.Fatalf("err = %v\nwant ErrInvalidArgument with %q", err, c.want)
			}
		})
	}
}

// nestTries queues n blocks in one another, with fn in the innermost.
func nestTries(p *Pipeline, n int, fn func(*Pipeline)) {
	if n == 0 {
		if fn != nil {
			fn(p)
		}
		return
	}
	try(p, func(p *Pipeline) { nestTries(p, n-1, fn) })
}

// What the sequential executor sends: a block is a nested transaction, whose SAVEPOINT goes with the first
// statement of its body.
func TestTryStatements(t *testing.T) {
	t.Parallel()
	ok := func(p *Pipeline) { queueOn(p, stepDesc) }
	failing := func(p *Pipeline) { queueOn(p, stepDesc).AssertRows(2) } // the driver reports one row
	for name, c := range map[string]struct {
		build func(p *Pipeline)
		want  []string // between BEGIN and COMMIT
	}{
		"empty blocks": {func(p *Pipeline) { try(p, nil).Else(nil); try(p, func(p *Pipeline) { try(p, nil) }) }, nil},
		"a body that sends nothing before it fails": {func(p *Pipeline) {
			ok(p)
			try(p, func(p *Pipeline) { p.Abort(errApp); ok(p) }).Else(ok)
		}, []string{"stmt", "stmt"}},
		"kept: the release is covered by the COMMIT": {func(p *Pipeline) { try(p, ok).Else(ok) }, []string{sp1, "stmt"}},
		"kept, with a statement behind it":           {func(p *Pipeline) { try(p, ok); ok(p) }, []string{sp1, "stmt", "stmt"}},
		"rolled back, the rest of the body not run": {func(p *Pipeline) {
			try(p, func(p *Pipeline) { failing(p); ok(p) }).Else(func(p *Pipeline) { queueElse(p) })
			ok(p)
		}, []string{sp1, "stmt", rb1, "stmt else", "stmt"}},
		"nested, the inner one rolled back": {func(p *Pipeline) {
			try(p, func(p *Pipeline) {
				ok(p)
				try(p, failing)
				ok(p)
			})
		}, []string{sp1, "stmt", "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp2_2", "stmt"}},
		"nested, the outer savepoint set by the inner statement": {func(p *Pipeline) {
			try(p, func(p *Pipeline) { try(p, failing).Else(ok) })
		}, []string{sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp2_2", "stmt"}},
		"a block in an arm not taken": {func(p *Pipeline) {
			f := queueOn(p, stepDesc)
			ifThen(p, f.NotFound(), func(p *Pipeline) { try(p, ok).Else(ok) })
		}, []string{"stmt"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{})
			must(t, DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { c.build(p); return nil }))
			want := []string(nil)
			if c.want != nil {
				want = slices.Concat([]string{"BEGIN"}, c.want, []string{"COMMIT"})
			}
			got := e.drv.entries()
			if c.want == nil && slices.Equal(got, []string{"BEGIN", "COMMIT"}) {
				return // PipelineTx begins before it knows what its pipeline sends
			}
			if !slices.Equal(got, want) {
				t.Errorf("sent:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
			}
		})
	}
}

// The futures and outcomes of a pipeline with blocks.
func TestTryReports(t *testing.T) {
	t.Parallel()
	errNo := errors.New("no")
	e := newLogEnv(t, &logDriver{rows: nil})
	var before, first, failing, after, inElse, notRun, skipped, noop, noopOK *ExecFuture
	var kept, dropped, aborted, nested, inDropped, unreached, untaken *Try[*Pipeline]
	var skippedChain *IfChain[*Pipeline]
	must(t, e.inTx(func(tx *Tx) error {
		var ran *Pipeline
		must(t, TxRun(e.ctx, tx, func(p *Pipeline) {
			ran = p
			before = queueOn(p, stepDesc)
			kept = try(p, func(p *Pipeline) { queueOn(p, stepDesc) }).Else(func(p *Pipeline) { notRun = queueOn(p, stepDesc) })
			dropped = try(p, func(p *Pipeline) {
				first = queueOn(p, stepDesc)
				nested = try(p, func(p *Pipeline) { queueOn(p, stepDesc) })
				skippedChain = ifThen(p, first.Found(), nil)
				failing = queueOn(p, stepDesc).AssertRows(2)
				after = queueOn(p, stepDesc)
				inDropped = try(p, nil)
			}).Label("dropped").Else(func(p *Pipeline) { inElse = queueOn(p, stepDesc) })
			aborted = try(p, func(p *Pipeline) {
				noop = p.QueueExecNoop().AssertRows(1)
				p.Abort(errNo)
			})
			try(p, func(p *Pipeline) { noopOK = p.QueueExecNoop() })
			untaken = try(p, nil)
			ifThen(p, before.NotFound(), func(p *Pipeline) {
				unreached = try(p, func(p *Pipeline) { skipped = queueOn(p, stepDesc) })
			})
			if err := kept.Err(); err != ErrFutureNotReady {
				t.Errorf("Err before the run: %v", err)
			}
		}))
		late := try(ran, func(p *Pipeline) { queueOn(p, stepDesc) })
		if err := late.Err(); !errors.Is(err, ErrPipelineRan) {
			t.Errorf("a block queued after the run: %v", err)
		}
		return nil
	}))
	rows := func(f *ExecFuture) error { _, err := f.RowsAffected(); return err }
	for name, got := range map[string]error{"before": rows(before), "the Else of a rolled back block": rows(inElse), "kept": kept.Err(), "untaken": untaken.Err()} {
		if got != nil {
			t.Errorf("%s: %v", name, got)
		}
	}
	for name, got := range map[string]error{"the Else of a committed block": rows(notRun), "a block in an arm not taken": unreached.Err(), "in it": rows(skipped)} {
		if !errors.Is(got, ErrBranchNotTaken) {
			t.Errorf("%s: %v", name, got)
		}
	}
	var rb *RolledBackError
	var ae *AssertionError
	own := dropped.Err()
	if !errors.As(own, &rb) || rb.Label != "dropped" || !errors.As(own, &ae) || ae.Op != 5 || !errors.Is(own, ErrRolledBack) || !errors.Is(own, ErrAssertionFailed) {
		t.Fatalf("dropped: %v", own)
	}
	if want := `sqlgen: try "dropped" rolled back: ` + ae.Error(); own.Error() != want {
		t.Errorf("message %q, want %q", own.Error(), want)
	}
	for name, got := range map[string]error{"a step that succeeded": rows(first), "the failing step": rows(failing), "a step that never ran": rows(after), "a block that committed in it": nested.Err(), "a block never reached": inDropped.Err()} {
		if got != own {
			t.Errorf("%s: %v, want the block's error", name, got)
		}
	}
	if !skippedChain.Skipped() || skippedChain.Taken(0) {
		t.Errorf("a chain in a rolled back block: skipped %v, taken %v", skippedChain.Skipped(), skippedChain.Taken(0))
	}
	if got := aborted.Err(); !errors.Is(got, ErrAssertionFailed) || !errors.Is(rows(noop), ErrRolledBack) || errors.Is(got, errNo) {
		t.Errorf("a failed assertion on an operation that sends nothing: %v", got)
	}
	if err := rows(noopOK); err != nil {
		t.Errorf("an operation that sends nothing, in a block: %v", err)
	}
	if got := (&RolledBackError{Cause: errNo}).Error(); got != "sqlgen: try rolled back: no" {
		t.Errorf("message of a block without a label: %q", got)
	}
}

// Failures a block does not catch fail the pipeline, and lose the transaction, whoever began it.
func TestTryFailuresNoBlockCatches(t *testing.T) {
	t.Parallel()
	errRefused := &mockError{msg: "refused", sqlState: "23505"}
	// A statement MySQL refuses leaves its transaction usable, so what loses it here is sqlgen's own rule.
	desc := engineExecDesc(EngineMySQL)
	// nth fails the n'th statement (not savepoint) that reaches the driver.
	nth := func(n int, err error) func() func(string) error {
		return func() func(string) error {
			seen := 0
			return func(entry string) error {
				if entry != "stmt" {
					return nil
				}
				if seen++; seen == n {
					return err
				}
				return nil
			}
		}
	}
	prefix := func(p string, err error) func() func(string) error {
		return func() func(string) error {
			return func(entry string) error {
				if strings.HasPrefix(entry, p) {
					return err
				}
				return nil
			}
		}
	}
	ok := func(p *Pipeline) { queueOn(p, desc) }
	two := func(p *Pipeline) {
		ok(p)
		try(p, func(p *Pipeline) { ok(p); ok(p) }).Else(ok)
		ok(p)
	}
	dropped := func(p *Pipeline) {
		try(p, func(p *Pipeline) { ok(p); p.Abort(errApp) }).Else(ok)
		ok(p)
	}
	for _, c := range []struct {
		name  string
		build func(*Pipeline)
		fail  func() func(string) error
		want  error
		// what is sent after BEGIN by the runtime's own transaction, InTx and a transaction the caller began
		private, managed, joined []string
		usable                   bool // the caller's transaction afterwards
	}{
		{name: "a statement of a body", build: two, fail: nth(2, errRefused), want: errRefused,
			private: []string{"stmt", sp1, "stmt", "ROLLBACK"},
			managed: []string{"stmt", sp1, "stmt", rb1, "ROLLBACK"},
			joined:  []string{"stmt", sp1, "stmt", rb1, rel1}},
		{name: "a statement of an Else", build: dropped, fail: nth(2, errRefused), want: errRefused,
			private: []string{sp1, "stmt", rb1, "stmt", "ROLLBACK"},
			managed: []string{sp1, "stmt", rb1, "stmt", "ROLLBACK"},
			joined:  []string{sp1, "stmt", rb1, rel1, "stmt"}, usable: true},
		{name: "the SAVEPOINT", build: two, fail: prefix("SAVEPOINT", errSavepoints), want: errSavepoints,
			private: []string{"stmt", sp1, "ROLLBACK"},
			managed: []string{"stmt", sp1, "ROLLBACK"},
			joined:  []string{"stmt", sp1}},
		{name: "the ROLLBACK TO", build: dropped, fail: prefix("ROLLBACK TO", errSavepoints), want: errSavepoints,
			private: []string{sp1, "stmt", rb1, "ROLLBACK"},
			managed: []string{sp1, "stmt", rb1, "ROLLBACK"},
			joined:  []string{sp1, "stmt", rb1}},
	} {
		for _, kind := range []string{"private", "managed", "joined"} {
			t.Run(c.name+", "+kind, func(t *testing.T) {
				t.Parallel()
				e := newLogEnv(t, &logDriver{})
				e.drv.fail = c.fail()
				var err error
				var want []string
				var report error
				var blockErr func() error
				build := func(p *Pipeline) {
					c.build(p)
					first := p.blocks()[0]
					blockErr = (&Try[*Pipeline]{b: first, p: p}).Err
				}
				switch kind {
				case "private":
					err = DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { build(p); return nil })
					want = c.private
				case "managed":
					report = e.inTx(func(tx *Tx) error {
						err = TxRun(e.ctx, tx, build)
						if serr := e.stmt(tx, EngineMySQL); !errors.Is(serr, ErrTxRollbackOnly) {
							t.Errorf("a statement afterwards: %v", serr)
						}
						return nil
					})
					want = c.managed
					if !errors.Is(report, ErrTxRollbackOnly) {
						t.Errorf("InTx: %v", report)
					}
				case "joined":
					tx, berr := e.db.db.Begin()
					must(t, berr)
					joined := JoinTx(&e.db, tx)
					err = TxRun(e.ctx, &joined, build)
					want = c.joined
					if got := e.drv.entries()[1:]; !slices.Equal(got, want) {
						t.Errorf("sent %q, want %q", got, want)
					}
					e.drv.failOn("nothing", nil)
					serr := e.stmt(&joined, EngineMySQL)
					if c.usable != (serr == nil) || !c.usable && !errors.Is(serr, ErrTxRollbackOnly) {
						t.Errorf("a statement afterwards: %v, usable %v", serr, c.usable)
					}
					must(t, TxClose(&joined), tx.Rollback())
				}
				if !errors.Is(err, c.want) || errors.Is(err, ErrRolledBack) {
					t.Errorf("err = %v, want %v", err, c.want)
				}
				if got := blockErr(); got != err {
					t.Errorf("the block of a failed pipeline reports %v", got)
				}
				if kind != "joined" {
					if got := e.drv.entries()[1:]; !slices.Equal(got, want) {
						t.Errorf("sent %q, want %q", got, want)
					}
				}
			})
		}
	}
}

func TestTryUnderAContextThatEnds(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.drv.fail = func(entry string) error {
		if entry == sp1 {
			cancel()
		}
		return nil
	}
	var block *Try[*Pipeline]
	err := DBPipelineTx(ctx, &e.db, nil, func(p *Pipeline) error {
		block = try(p, func(p *Pipeline) { queueOn(p, stepDesc); queueOn(p, stepDesc) })
		return nil
	})
	if !errors.Is(err, context.Canceled) || block.Err() != err {
		t.Fatalf("err = %v, the block's %v", err, block.Err())
	}
	if got := e.drv.entries(); slices.Contains(got, "COMMIT") {
		t.Errorf("sent %q", got)
	}
}

// A context that ends behind the last statement of a body leaves the body's work undone and, like any failure no
// block catches, a transaction the caller began rollback-only.
func TestTryUnderAContextThatEndsWithTheBody(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	tx, err := e.db.db.Begin()
	must(t, err)
	joined := JoinTx(&e.db, tx)
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.drv.fail = func(entry string) error {
		if entry == sp1 {
			e.drv.fail = func(string) error { cancel(); return nil } // the body's statement
		}
		return nil
	}
	err = TxRun(ctx, &joined, func(p *Pipeline) {
		queueOn(p, stepDesc)
		try(p, func(p *Pipeline) { queueOn(p, stepDesc) })
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, sent %q", err, e.drv.entries())
	}
	e.drv.failOn("nothing", nil)
	if serr := e.stmt(&joined, EngineMySQL); !errors.Is(serr, ErrTxRollbackOnly) {
		t.Errorf("a statement afterwards: %v", serr)
	}
	must(t, TxClose(&joined), tx.Rollback())
	e.wantLog("BEGIN", "stmt", sp1, "stmt", rb1, rel1, "ROLLBACK")
}

// A block whose rollback fails did not roll back, whatever had made the transaction rollback-only before.
func TestTryWhoseRollbackFailsInADoomedTransaction(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{rows: int64(1)})
	var runErr, txErr error
	var block *Try[*Pipeline]
	txErr = e.inTx(func(tx *Tx) error {
		e.drv.fail = func(entry string) error {
			if !strings.HasPrefix(entry, "ROLLBACK TO") {
				return nil
			}
			// the run beside the block already made the transaction rollback-only: the failure of the rollback is
			// what aborts it
			if f := tx.tc.scope.failure.Load(); f == nil || f.Aborted {
				t.Errorf("before the rollback of the block fails, the transaction's failure is %v", f)
			}
			return errSavepoints
		}
		runErr = TxRun(e.ctx, tx, func(p *Pipeline) {
			block = try(p, func(p *Pipeline) {
				QueueRow(p, stepDesc.StmtID, stepDesc, RenderInput{}, MakeVariantKey(stepDesc.StmtID, 0, 0, 0), nil, nil, nil, func(r RowScanner, d *int64) error {
					// a run of the level around the block is refused, which dooms the transaction
					if err := TxRun(e.ctx, tx, func(*Pipeline) {}); err == nil {
						t.Error("a run beside the block was admitted")
					}
					return r.Scan(d)
				})
				p.Abort(errApp)
			}).Else(func(p *Pipeline) { queueElse(p) })
		})
		return nil
	})
	if !errors.Is(runErr, errSavepoints) || !errors.Is(runErr, ErrTxAborted) || errors.Is(runErr, ErrRolledBack) || slices.Contains(e.drv.entries(), "stmt else") {
		t.Errorf("Run: %v", runErr)
	}
	if block.Err() != runErr || !errors.Is(txErr, ErrTxRollbackOnly) {
		t.Errorf("block: %v, InTx: %v", block.Err(), txErr)
	}
}

// A panic out of a body (a result's scan function) leaves nothing committed, and the transaction InTx manages
// rollback-only, however the callback goes on.
func TestTryPanicInABody(t *testing.T) {
	t.Parallel()
	build := func(p *Pipeline) {
		try(p, func(p *Pipeline) {
			QueueRow(p, stepDesc.StmtID, stepDesc, RenderInput{}, MakeVariantKey(stepDesc.StmtID, 0, 0, 0), nil, nil, nil, func(RowScanner, *int64) error {
				panic("in the scan")
			})
		})
	}
	recovered := func(fn func()) (r any) {
		defer func() { r = recover() }()
		fn()
		return nil
	}
	for name, run := range map[string]func(e *logEnv) any{
		"private": func(e *logEnv) any {
			return recovered(func() { _ = DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { build(p); return nil }) })
		},
		"a standalone Pipeline's own": func(e *logEnv) any {
			return recovered(func() { _ = DBPipeline(e.ctx, &e.db, func(p *Pipeline) error { build(p); return nil }) })
		},
		"managed": func(e *logEnv) (r any) {
			err := e.inTx(func(tx *Tx) error {
				r = recovered(func() { _ = TxRun(e.ctx, tx, build) })
				return nil
			})
			if !errors.Is(err, ErrTxRollbackOnly) {
				e.t.Errorf("InTx: %v", err)
			}
			return r
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{rows: int64(1)})
			if r := run(e); r != "in the scan" {
				t.Errorf("recovered %v", r)
			}
			if got := e.drv.entries(); slices.Contains(got, "COMMIT") || got[len(got)-1] != "ROLLBACK" {
				t.Errorf("sent %q", got)
			}
		})
	}
}

// A panic in the driver, met in a body, leaves the transaction the caller began rollback-only too: the caller may
// recover it and commit what stood before the block. The savepoint of the block is undone first.
func TestTryPanicInABodyOfAJoinedTransaction(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{rows: int64(1)})
	sqlTx, err := e.db.db.Begin()
	must(t, err)
	joined := JoinTx(&e.db, sqlTx)
	stmts := 0
	e.drv.fail = func(entry string) error {
		if entry == "stmt" {
			if stmts++; stmts == 2 {
				panic("in the driver")
			}
		}
		return nil
	}
	func() {
		defer func() { _ = recover() }()
		_ = TxRun(e.ctx, &joined, func(p *Pipeline) {
			queueOn(p, stepDesc) // stands if the caller commits
			try(p, func(p *Pipeline) { queueOn(p, stepDesc) })
		})
	}()
	e.drv.fail = nil
	if serr := e.stmt(&joined, EngineMySQL); !errors.Is(serr, ErrTxRollbackOnly) {
		t.Errorf("a statement afterwards: %v", serr)
	}
	must(t, TxClose(&joined), sqlTx.Rollback())
}

// A run that leaves through runtime.Goexit (t.FailNow in a result's scan function) rolls the transaction it began
// for itself back and gives its connection back, as a panic does.
func TestPipelineRunLeavingThroughGoexit(t *testing.T) {
	t.Parallel()
	exits := func(p *Pipeline) {
		QueueRow(p, stepDesc.StmtID, stepDesc, RenderInput{}, MakeVariantKey(stepDesc.StmtID, 0, 0, 0), nil, nil, nil, func(RowScanner, *int64) error {
			stdruntime.Goexit()
			return nil
		})
	}
	for name, run := range map[string]func(e *logEnv){
		"PipelineTx": func(e *logEnv) {
			_ = DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { exits(p); return nil })
		},
		"PipelineTx, in a block": func(e *logEnv) {
			_ = DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { try(p, exits); return nil })
		},
		"standalone": func(e *logEnv) {
			_ = DBPipeline(e.ctx, &e.db, func(p *Pipeline) error { exits(p); return nil })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{rows: int64(1)})
			done := make(chan struct{})
			go func() { defer close(done); run(e) }()
			<-done
			if got := e.drv.entries(); slices.Contains(got, "COMMIT") || got[len(got)-1] != "ROLLBACK" {
				t.Errorf("sent %q", got)
			}
			if n := e.db.db.Stats().InUse; n != 0 {
				t.Errorf("%d connections still in use", n)
			}
		})
	}
}

// A block needs its level of the transaction to itself, the levels that Try bodies and nested PipelineTx open
// included: a view made meanwhile belongs to the innermost one.
func TestTryBesideOtherWorkOfItsLevel(t *testing.T) {
	t.Parallel()
	// peerThenBlock queues a read during whose scan work of another view of sqlTx is admitted, which ends when
	// its level is waited for, and a block.
	peerThenBlock := func(t *testing.T, p *Pipeline, sqlTx *sql.Tx, ran chan struct{}, peers *sync.WaitGroup) {
		QueueRow(p, stepDesc.StmtID, stepDesc, RenderInput{}, MakeVariantKey(stepDesc.StmtID, 0, 0, 0), nil, nil, nil, func(r RowScanner, d *int64) error {
			view := registerTxStmtCache(sqlTx)
			must(t, view.admit())
			peers.Add(1) // only a scan that ran has a peer to wait for
			go func() {
				defer peers.Done()
				awaitClosing(t, view.scope, ran)
				view.leave()
				must(t, view.Close())
			}()
			return r.Scan(d)
		})
		try(p, func(p *Pipeline) { queueOn(p, stepDesc) })
	}
	for name, run := range map[string]func(t *testing.T, e *logEnv, tx *Tx, ran chan struct{}, peers *sync.WaitGroup) error{
		"in a body": func(t *testing.T, e *logEnv, tx *Tx, ran chan struct{}, peers *sync.WaitGroup) error {
			return TxRun(e.ctx, tx, func(p *Pipeline) {
				try(p, func(p *Pipeline) { peerThenBlock(t, p, tx.tc.tx, ran, peers) })
			})
		},
		"in a nested PipelineTx": func(t *testing.T, e *logEnv, tx *Tx, ran chan struct{}, peers *sync.WaitGroup) error {
			return RunPipelineTx(e.ctx, tx.db, tx.cache, tx.tc, false, 0, nil, nil, func(p *Pipeline) error {
				peerThenBlock(t, p, tx.tc.tx, ran, peers)
				return nil
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{rows: int64(1)})
			sqlTx, err := e.db.db.Begin()
			must(t, err)
			joined := JoinTx(&e.db, sqlTx) // its views find each other; those of a sqlgen.DB's own InTx do not
			ran, peers := make(chan struct{}), new(sync.WaitGroup)
			var once sync.Once
			endRun := func() { once.Do(func() { close(ran) }) }
			t.Cleanup(func() { // also when the run returned before a scan started the peer, or the test failed
				endRun()
				peers.Wait()
				if err := errors.Join(TxClose(&joined), sqlTx.Rollback()); err != nil {
					t.Error(err)
				}
			})
			runErr := run(t, e, &joined, ran, peers)
			endRun()
			if !errors.Is(runErr, ErrInvalidArgument) || !strings.Contains(runErr.Error(), "a Try block cannot start") {
				t.Fatalf("err = %v, sent %q", runErr, e.drv.entries())
			}
		})
	}
}

// A block needs its level of the transaction to itself.
func TestTryOnABusyTransaction(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{rows: int64(1)})
	var runErr error
	err := e.inTx(func(tx *Tx) error {
		end := e.readRows(tx)
		defer end()
		runErr = TxRun(e.ctx, tx, func(p *Pipeline) {
			try(p, func(p *Pipeline) { queueOn(p, stepDesc) })
		})
		return nil
	})
	if !errors.Is(runErr, ErrInvalidArgument) || !strings.Contains(runErr.Error(), "a Try block cannot start") || !errors.Is(err, ErrTxRollbackOnly) {
		t.Fatalf("Run: %v, InTx: %v", runErr, err)
	}
	e.wantLog("BEGIN", "stmt", "ROLLBACK") // the query, recorded as it is: nothing else
}

// A transaction lost while a pipeline run is under way sets no further savepoint.
func TestTryInATransactionLostDuringTheRun(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{rows: int64(1)})
	var runErr error
	err := e.inTx(func(tx *Tx) error {
		runErr = TxRun(e.ctx, tx, func(p *Pipeline) {
			// The result of the first operation is read while the run is under way.
			QueueRow(p, stepDesc.StmtID, stepDesc, RenderInput{}, MakeVariantKey(stepDesc.StmtID, 0, 0, 0), nil, nil, nil, func(r RowScanner, d *int64) error {
				if err := TxRun(e.ctx, tx, nil); !errors.Is(err, ErrNilArgument) {
					t.Errorf("a run without a build: %v", err)
				}
				return r.Scan(d)
			})
			try(p, func(p *Pipeline) { queueOn(p, stepDesc) })
		})
		return nil
	})
	if !errors.Is(runErr, ErrTxRollbackOnly) || !errors.Is(runErr, ErrNilArgument) || !errors.Is(err, ErrTxRollbackOnly) {
		t.Fatalf("Run: %v, InTx: %v", runErr, err)
	}
	e.wantLog("BEGIN", "stmt", "ROLLBACK")
}

// Blocks count against the nesting bound with the nested transactions around them.
func TestTryDepthInNestedTransactions(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	var within func(tx *Tx, levels, blocks int) error
	within = func(tx *Tx, levels, blocks int) error {
		if levels > 0 {
			return e.nested(tx, func(in *Tx) error { return within(in, levels-1, blocks) })
		}
		return TxRun(e.ctx, tx, func(p *Pipeline) {
			queueOn(p, stepDesc) // sent before the blocks, were the run not refused as a whole
			nestTries(p, blocks, func(p *Pipeline) { queueOn(p, stepDesc) })
		})
	}
	must(t, e.inTx(func(tx *Tx) error { return within(tx, maxNesting-4, 4) }))
	sent := len(e.drv.entries())
	err := e.inTx(func(tx *Tx) error { return within(tx, maxNesting-4, 5) })
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "the recursion does not end") {
		t.Fatalf("err = %v", err)
	}
	if got := e.drv.entries()[sent:]; !slices.Equal(got, []string{"BEGIN", "ROLLBACK"}) {
		t.Errorf("sent %q", got)
	}
}

// A serialization failure in a block is not the block's: the root runs the whole transaction again.
func TestTryIsRetriedByTheRootOnly(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	e.drv.fail = func(entry string) error {
		if entry == "stmt" {
			e.drv.fail = nil
			return pgSerialize
		}
		return nil
	}
	attempts := 0
	var block *Try[*Pipeline]
	must(t, DBPipelineTx(e.ctx, &e.db, []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 1})}, func(p *Pipeline) error {
		attempts++
		block = try(p, func(p *Pipeline) { queueOn(p, stepDesc) }).Else(func(p *Pipeline) { queueOn(p, stepDesc) })
		return nil
	}))
	if attempts != 2 || block.Err() != nil {
		t.Fatalf("attempts %d, block %v", attempts, block.Err())
	}
	// the failed transaction ended before the second one began, which is the only one committed
	got := e.drv.entries()
	begins := []int{}
	for i, entry := range got {
		if entry == "BEGIN" {
			begins = append(begins, i)
		}
	}
	if len(begins) != 2 || got[begins[1]-1] != "ROLLBACK" || slices.Contains(got[:begins[1]], "COMMIT") || got[len(got)-1] != "COMMIT" || slices.Contains(got[begins[1]:], "ROLLBACK") {
		t.Errorf("sent %q", got)
	}
}

// A wire driver that does not implement wire.TryPipeliner is not handed a pipeline with a block: it takes the
// sequential path, counted as such, and is refused where the single round trip is required. An asserted no-op is
// declined as it is without blocks. A pipeline with nothing to send is neither.
func TestTryNeedsATryPipeliner(t *testing.T) {
	t.Parallel()
	builds := map[string]func(*Pipeline){
		"statements": func(p *Pipeline) { queueOn(p, stepDesc); try(p, func(p *Pipeline) { queueOn(p, stepDesc) }) },
		// an operation with nothing to send, asserted in a block, is not what the batch is declined for
		"with an asserted no-op": func(p *Pipeline) {
			queueOn(p, stepDesc)
			try(p, func(p *Pipeline) { p.QueueExecNoop().AssertRows(1) })
		},
	}
	nothing := func(p *Pipeline) { try(p, nil); try(p, func(p *Pipeline) { p.QueueExecNoop() }) }
	e := newLogEnv(t, &logDriver{wire: 1}, WithWire(WireRequired))
	must(t, DBPipeline(e.ctx, &e.db, func(p *Pipeline) error { nothing(p); return nil }))
	if got := e.drv.entries(); len(got) != 0 || DBStats(&e.db).SequentialPipelines != 0 {
		t.Errorf("nothing to send: sent %q", got)
	}
	run := map[string]func(e *logEnv, build func(*Pipeline)) error{
		"Pipeline": func(e *logEnv, build func(*Pipeline)) error {
			return DBPipeline(e.ctx, &e.db, func(p *Pipeline) error { build(p); return nil })
		},
		"PipelineTx": func(e *logEnv, build func(*Pipeline)) error {
			return DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { build(p); return nil })
		},
		"InTx": func(e *logEnv, build func(*Pipeline)) error {
			return e.inTx(func(tx *Tx) error { return TxRun(e.ctx, tx, build) })
		},
		"nested": func(e *logEnv, build func(*Pipeline)) error {
			return e.inTx(func(tx *Tx) error {
				return e.nested(tx, func(in *Tx) error { return TxRun(e.ctx, in, build) })
			})
		},
		"joined": func(e *logEnv, build func(*Pipeline)) error {
			tx, err := e.db.db.Begin()
			if err != nil {
				return err
			}
			joined := JoinTx(&e.db, tx)
			err = TxRun(e.ctx, &joined, build)
			return errors.Join(err, TxClose(&joined), tx.Rollback())
		},
	}
	for name, fn := range run {
		for kind, build := range builds {
			for _, wire := range []int{1, 2} {
				for _, mode := range []WireMode{WirePreferred, WireRequired, WireOff} {
					t.Run(fmt.Sprint(name, " ", kind, " wire ", wire, " mode ", mode), func(t *testing.T) {
						t.Parallel()
						e := newLogEnv(t, &logDriver{wire: wire}, WithWire(mode))
						err := fn(e, build)
						st := DBStats(&e.db)
						sent := e.drv.entries()
						if i := slices.IndexFunc(sent, func(s string) bool { return strings.Contains(s, "batch") }); i >= 0 {
							t.Errorf("sent %q", sent)
						}
						if mode == WireRequired {
							var wr *WireRequiredError
							if !errors.As(err, &wr) || !errors.Is(err, ErrWireNotApplicable) || slices.Contains(sent, "stmt") {
								t.Fatalf("err = %v, sent %q", err, sent)
							}
							return
						}
						must(t, err)
						want := FallbackTry
						switch {
						case mode == WireOff:
							want = FallbackWireOff
						case kind != "statements":
							want = FallbackStatement
						}
						if st.SequentialPipelines != 1 || st.WirePipelines != 0 || st.FallbackReasons[want] != 1 {
							t.Errorf("sequential %d, wire %d, reasons %v", st.SequentialPipelines, st.WirePipelines, st.FallbackReasons)
						}
					})
				}
			}
		}
	}
	if FallbackTry.String() != "try-block" {
		t.Error(FallbackTry.String())
	}
}

// What is sent for a pipeline whose operations send no SQL (empty VALUES): nothing, unless an assertion on one of
// them sits in a block, which is decided only when the block runs. Then a pipeline of a generated package (one
// that knows its engine) begins its transaction, takes the sequential path and, where the single round trip is
// required, is refused.
func TestTryAssertedOperationWithNothingToSend(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		build   func(*Pipeline)
		refused bool
	}{
		"unasserted": {func(p *Pipeline) { try(p, func(p *Pipeline) { p.QueueExecNoop() }) }, false},
		"asserted":   {func(p *Pipeline) { try(p, func(p *Pipeline) { p.QueueExecNoop().AssertRows(0) }) }, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{wire: 1}, WithWire(WireRequired))
			err := RunPipelineTx(e.ctx, e.db.db, e.db.cache, nil, true, EnginePostgres, nil, nil, func(p *Pipeline) error { c.build(p); return nil })
			var wr *WireRequiredError
			if refused := errors.As(err, &wr); refused != c.refused || (!c.refused && err != nil) {
				t.Errorf("err = %v, sent %q", err, e.drv.entries())
			}
			if sent := e.drv.entries(); slices.Contains(sent, "stmt") {
				t.Errorf("sent %q", sent)
			}
		})
	}
}
