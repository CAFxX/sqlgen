package mysqlwire_test

// Try blocks on the real engines, with a statement of the blocks made to fail: the counterpart of the integration
// module's TestRealEngineTryWireFaults for pgxwire.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/mysqlwire"
)

var errTryStop = errors.New("stop")

func tryq(p *genrt.Pipeline, fn func(*genrt.Pipeline)) *genrt.Try[*genrt.Pipeline] {
	return genrt.QueueTry(p, fn, func(h *genrt.Pipeline) *genrt.Pipeline { return h })
}

// tryPrograms have blocks of every shape: a caught failed assertion, one that holds, an Abort, with and without an
// Else, nested, in If arms, around result sets, and outcomes read after them. Each runs on the rows at+1, at+2,
// at+3 (at+9 is none).
var tryPrograms = []func(k *kv, p *genrt.Pipeline, at int64){
	func(k *kv, p *genrt.Pipeline, at int64) {
		k.Upd(p, 1, at+1)
		b := tryq(p, func(p *genrt.Pipeline) {
			k.Upd(p, 1, at+2)
			k.Upd(p, 1, at+9).AssertRows(1)
		}).Else(func(p *genrt.Pipeline) { k.Upd(p, 10, at+3) })
		tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 2, at+2).AssertRows(1) }).Else(
			func(p *genrt.Pipeline) { k.Upd(p, 20, at+3) })
		ifp(p, b.RolledBack(), func(p *genrt.Pipeline) { k.Upd(p, 100, at+1) })
	},
	func(k *kv, p *genrt.Pipeline, at int64) {
		var inner *genrt.Try[*genrt.Pipeline]
		outer := tryq(p, func(p *genrt.Pipeline) {
			k.Upd(p, 1, at+1)
			inner = tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, at+2).AssertRows(0) }).Else(
				func(p *genrt.Pipeline) { k.Upd(p, 1, at+3) })
			tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, at+2) })
			k.Upd(p, 1, at+9).AssertRows(1)
		}).Else(func(p *genrt.Pipeline) { k.Upd(p, 50, at+3) })
		ifp(p, outer.RolledBack(), func(p *genrt.Pipeline) { k.Upd(p, 7, at+1) })
		tryq(p, func(p *genrt.Pipeline) {
			k.Upd(p, 1, at+2)
			inner = tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, at+1) }).Else(
				func(p *genrt.Pipeline) { k.Upd(p, 1, at+3) })
			ifp(p, inner.Committed(), func(p *genrt.Pipeline) { k.Upd(p, 1000, at+3) })
		})
	},
	func(k *kv, p *genrt.Pipeline, at int64) { // blocks in both arms of an If, and Aborts behind a condition
		hit, miss := k.Upd(p, 1, at+1), k.Upd(p, 1, at+9)
		ifp(p, miss.Found(), func(p *genrt.Pipeline) {
			tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 100, at+2) }).Else(
				func(p *genrt.Pipeline) { k.Upd(p, 100, at+3) })
		}).Else(func(p *genrt.Pipeline) {
			b := tryq(p, func(p *genrt.Pipeline) {
				k.Upd(p, 1, at+2)
				ifp(p, hit.Found(), func(p *genrt.Pipeline) { p.Abort(errTryStop) })
			}).Else(func(p *genrt.Pipeline) { k.Upd(p, 1, at+3) })
			tryq(p, func(p *genrt.Pipeline) {
				ifp(p, miss.Found(), func(p *genrt.Pipeline) { p.Abort(errTryStop) })
				k.Upd(p, 2, at+3)
			})
			ifp(p, b.RolledBack(), func(p *genrt.Pipeline) { k.Upd(p, 1000, at+1) })
		})
	},
	func(k *kv, p *genrt.Pipeline, at int64) { // result sets before, in and after blocks that are rolled back
		k.Get(p, at+1)
		tryq(p, func(p *genrt.Pipeline) {
			k.Get(p, at+2)
			k.Upd(p, 1, at+2)
			k.Get(p, at+9).AssertFound()
		}).Else(func(p *genrt.Pipeline) { k.Get(p, at+3) })
		tryq(p, func(p *genrt.Pipeline) {
			k.Upd(p, 3, at+3)
			p.Abort(errTryStop)
		})
		k.Get(p, at+2)
	},
	func(k *kv, p *genrt.Pipeline, at int64) { // a block in an If arm not taken: neither committed nor rolled back
		miss := k.Upd(p, 1, at+9)
		var b *genrt.Try[*genrt.Pipeline]
		ifp(p, miss.Found(), func(p *genrt.Pipeline) {
			b = tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, at+1).AssertRows(1) })
		})
		ifp(p, b.Committed(), func(p *genrt.Pipeline) { k.Upd(p, 100, at+2) })
		ifp(p, b.RolledBack().Not(), func(p *genrt.Pipeline) { k.Upd(p, 1000, at+3) })
	},
}

// A tryFault makes the statement number at (counted over every round trip) among its sites fail.
type tryFault struct {
	mu        sync.Mutex
	kind      tryFaultKind
	at, sites int
}

// tryFaultKind is how a tryFault fails a statement, and which statements are its sites.
type tryFaultKind uint8

const (
	// tryFaultMissing replaces a statement of the blocks by one that reads a table that does not exist (1146).
	tryFaultMissing tryFaultKind = iota
	// tryFaultSyntax makes any statement up to the one that commits not SQL (1064), from its end on: the server
	// quotes up to 80 characters of what follows, which behind the last statement of a block's body is the end of
	// the block, and must not be taken for it (genrt.MySQLBatch.TryResume).
	tryFaultSyntax
	numTryFaultKinds
)

// tryStmtRe matches the statements of the blocks; a PREPARE, EXECUTE or DEALLOCATE behind the end of a block is
// one too, and so is every SET @sqlgen_p=-1 but the one that begins the batch.
var tryStmtRe = regexp.MustCompile(
	`^(SET @sqlgen_[tu]\d+=|SET @sqlgen_q=IF\(@sqlgen_t|((RELEASE |ROLLBACK TO )?SAVEPOINT sqlgen_sp_t\d+b)$)`)

func (f *tryFault) rewrite(text string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	stmts := strings.Split(text, ";")
	end := false        // behind the SET @sqlgen_q of the end of a block
	committing := false // behind the SET @sqlgen_q that decides between COMMIT and ROLLBACK
	committed := false  // behind the statement that commits
	for i, s := range stmts {
		site := tryStmtRe.MatchString(s) || i > 0 && s == "SET @sqlgen_p=-1"
		switch {
		case strings.HasPrefix(s, "SET @sqlgen_q=IF(@sqlgen_t"):
			end = true
		case end && (strings.HasPrefix(s, "PREPARE ") || strings.HasPrefix(s, "EXECUTE ")):
			site = true
		case end && strings.HasPrefix(s, "DEALLOCATE "):
			site, end = true, false
		}
		if f.kind == tryFaultSyntax {
			site = s != "" && !committed
		}
		switch {
		case strings.HasPrefix(s, "SET @sqlgen_q=IF(@sqlgen_f<0,'COMMIT'"):
			committing = true
		case s == "COMMIT" || committing && strings.HasPrefix(s, "EXECUTE "):
			committed = true
		}
		if !site {
			continue
		}
		if f.sites == f.at {
			if f.kind == tryFaultSyntax {
				stmts[i] = s + " ) sqlgen_fault" // a parenthesis that closes nothing: the server fails at it
			} else {
				stmts[i] = "SELECT sqlgen_fault FROM sqlgen_fault_none"
			}
		}
		f.sites++
	}
	return strings.Join(stmts, ";")
}

// tryFaultRun runs program, with the context pctx, on the rows at+1..at+3 and returns their values after it, and
// the pipeline's error.
func tryFaultRun(t *testing.T, pctx context.Context, k *kv, plain, db *sql.DB,
	program func(*kv, *genrt.Pipeline, int64),
	at int64, flush bool) (string, error) {
	t.Helper()
	ctx := ctxT(t)
	if _, err := plain.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, v) VALUES (%d, 10), (%d, 60), (%d, 20)",
		k.table, at+1, at+2, at+3)); err != nil {
		t.Fatal(err)
	}
	var err error
	if flush {
		err = k.flush(pctx, db, func(p *genrt.Pipeline) { program(k, p, at) })
	} else {
		err = k.tx(pctx, db, nil, nil, func(p *genrt.Pipeline) error { program(k, p, at); return nil })
	}
	return tryRows(t, k, plain, at), err
}

// tryRows returns the values of the rows at+1..at+3.
func tryRows(t *testing.T, k *kv, plain *sql.DB, at int64) string {
	t.Helper()
	var v string
	q := fmt.Sprintf("SELECT GROUP_CONCAT(v ORDER BY id) FROM %s WHERE id > %d AND id < %d", k.table, at, at+10)
	if err := plain.QueryRowContext(ctxT(t), q).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// A failure of any statement the blocks add fails the pipeline with that failure, and nothing is committed: the
// batch is rolled back and the session is left clean. A failure of a statement the batch never reaches (on MySQL,
// behind the end of a block that stops it) changes nothing: the outcome is the sequential run's.
func TestTryBlockFaults(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _ *sql.DB, plain *sql.DB) {
		t.Parallel()
		k := newKVTable(t, plain)
		var at atomic.Int64 // the rows of every run are new
		var fired, skipped atomic.Int64
		t.Run("lanes", func(t *testing.T) {
			for lane := range tryLanes {
				t.Run(strconv.Itoa(lane), func(t *testing.T) {
					t.Parallel()
					f, n := tryFaultLane(t, e, k, plain, lane, &at)
					fired.Add(f)
					skipped.Add(n)
				})
			}
		})
		if fired.Load() == 0 || (e.maria || e.tidb) != (skipped.Load() == 0) {
			t.Errorf("%d faults fired, %d not reached", fired.Load(), skipped.Load())
		}
		t.Logf("%d faults fired, %d not reached", fired.Load(), skipped.Load())
	})
}

// tryLanes is the number of connections that inject the faults of an engine in parallel.
const tryLanes = 4

// tryFaultLane injects the faults lane, lane+tryLanes, ... of every program, in a pool of its own, and returns how
// many fired and how many were not reached.
func tryFaultLane(t *testing.T, e testEngine, k *kv, plain *sql.DB, lane int, at *atomic.Int64) (fired, skipped int64) {
	f := &tryFault{at: -1}
	db, err := mysqlwire.OpenDBRewriting(e.dsn, f.rewrite)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	set := func(kind tryFaultKind, n int) (sites int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		sites, f.kind, f.at, f.sites = f.sites, kind, n, 0
		return sites
	}
	for pi, program := range tryPrograms {
		for _, flush := range []bool{false, true} {
			want, err := tryFaultRun(t, ctxT(t), k, plain, plain, program, at.Add(10), flush)
			if err != nil {
				t.Fatalf("program %d, flush %v: sequentially: %v", pi, flush, err)
			}
			for kind := range numTryFaultKinds {
				if kind == tryFaultSyntax && (e.maria || e.tidb) {
					continue // a server that prepares ROLLBACK TO SAVEPOINT never stops at an end to mistake
				}
				name := fmt.Sprintf("program %d, flush %v, fault kind %d", pi, flush, kind)
				set(kind, -1)
				got, err := tryFaultRun(t, ctxT(t), k, plain, db, program, at.Add(10), flush)
				if err != nil || got != want {
					t.Fatalf("%s, no fault: %v, %s, want %s", name, err, got, want)
				}
				sites := set(kind, -1)
				if sites == 0 { // rewrite sees only the batches of the single-round-trip path
					t.Fatalf("%s did not run in one batch", name)
				}
				for i := lane; i < sites; i += tryLanes {
					set(kind, i)
					got, err := tryFaultRun(t, ctxT(t), k, plain, db, program, at.Add(10), flush)
					switch {
					case err == nil && got != want:
						t.Errorf("%s, statement %d of %d, not reached: %s, want %s", name, i, sites, got, want)
					case err == nil:
						skipped++
					case !strings.Contains(err.Error(), "sqlgen_fault"):
						t.Errorf("%s, statement %d of %d: the pipeline failed with %v, not with the failure",
							name, i, sites, err)
					case got != "10,60,20":
						t.Errorf("%s, statement %d of %d: %v, and the database holds %s", name, i, sites, err, got)
					case errors.Is(err, sqlgen.ErrCommittedResultUnreadable):
						t.Errorf("%s, statement %d of %d: %v says the transaction committed", name, i, sites, err)
					default:
						fired++
						companionClean(t, e, db)
					}
				}
			}
		}
	}
	return fired, skipped
}

// endingCtx is a context the test ends, with err, where it chooses: a cancellation or an expired deadline, without
// waiting for one. The contexts derived from it end with it, at once (AfterFunc, which context.WithCancel and the
// like use for a parent that has it).
type endingCtx struct {
	context.Context // its values only
	err             error
	done            chan struct{}
	mu              sync.Mutex
	ended           bool
	after           []*afterFunc
}

type afterFunc struct {
	f     func()
	state int // 0: waiting, 1: run, 2: stopped
}

func newEndingCtx(err error) *endingCtx {
	return &endingCtx{Context: context.Background(), err: err, done: make(chan struct{})}
}

func (c *endingCtx) Done() <-chan struct{} { return c.done }

func (c *endingCtx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return c.err
	}
	return nil
}

// end ends c and runs what waits for it.
func (c *endingCtx) end() {
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	c.ended = true
	close(c.done)
	var run []func()
	for _, a := range c.after {
		if a.state == 0 {
			a.state = 1
			run = append(run, a.f)
		}
	}
	c.mu.Unlock()
	for _, f := range run {
		f()
	}
}

// AfterFunc arranges for f to run when c ends (at once if it has).
func (c *endingCtx) AfterFunc(f func()) (stop func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := &afterFunc{f: f}
	if c.ended {
		a.state = 1
		go f()
	} else {
		c.after = append(c.after, a)
	}
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if a.state != 0 {
			return false
		}
		a.state = 2
		return true
	}
}

// The context ends, by a cancellation or an expired deadline, before each round trip of each program's batch (one on
// MariaDB and TiDB; on MySQL one more for each block rolled back): the pipeline fails with the context's error,
// known not to have committed, nothing more is sent, nothing is committed, and the session is left clean, with no
// transaction open for the next pipeline's START TRANSACTION to commit.
func TestTryBlockContextEnds(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _ *sql.DB, plain *sql.DB) {
		t.Parallel()
		k := newKVTable(t, plain)
		var (
			mu          sync.Mutex
			turn, endAt int
			ending      *endingCtx
		)
		db, err := mysqlwire.OpenDBRewriting(e.dsn, func(s string) string {
			mu.Lock()
			defer mu.Unlock()
			if turn == endAt {
				ending.end()
			}
			turn++
			return s
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		at := int64(0) // the rows of every run are new
		run := func(ctx *endingCtx, end int, program func(*kv, *genrt.Pipeline, int64),
			flush bool) (string, error, int) {
			mu.Lock()
			turn, endAt, ending = 0, end, ctx
			mu.Unlock()
			at += 10
			var pctx context.Context = ctx
			if ctx == nil {
				pctx = ctxT(t)
			}
			got, err := tryFaultRun(t, pctx, k, plain, db, program, at, flush)
			mu.Lock()
			defer mu.Unlock()
			return got, err, turn
		}
		ended := 0
		for pi, program := range tryPrograms {
			for _, flush := range []bool{false, true} {
				name := fmt.Sprintf("program %d, flush %v", pi, flush)
				_, err, turns := run(nil, -1, program, flush)
				if err != nil || turns == 0 {
					t.Fatalf("%s: %v after %d round trips", name, err, turns)
				}
				for end := range turns {
					for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
						got, err, sent := run(newEndingCtx(cause), end, program, flush)
						switch {
						case !errors.Is(err, cause):
							t.Fatalf("%s, %v before round trip %d of %d: err = %v", name, cause, end+1, turns, err)
						case errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) ||
							errors.Is(err, sqlgen.ErrCommittedResultUnreadable):
							t.Fatalf("%s, %v before round trip %d of %d: %v does not say that nothing was committed",
								name, cause, end+1, turns, err)
						case sent != end+1:
							t.Fatalf("%s, %v before round trip %d of %d: %d sent", name, cause, end+1, turns, sent-1)
						case got != "10,60,20":
							t.Fatalf("%s, %v before round trip %d of %d: the database holds %s",
								name, cause, end+1, turns, got)
						}
						companionClean(t, e, db)
						if got := tryRows(t, k, plain, at); got != "10,60,20" {
							t.Fatalf("%s, %v before round trip %d of %d: then the database holds %s",
								name, cause, end+1, turns, got)
						}
						ended++
					}
				}
			}
		}
		t.Logf("%d runs ended between round trips", ended)
	})
}

// A batch takes one round trip on MariaDB and TiDB, and on MySQL one more for each block it rolls back (nested ones
// included).
func TestTryBlockTurns(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _, plain *sql.DB) {
		t.Parallel()
		k := newKVTable(t, plain)
		var turns atomic.Int32
		db, err := mysqlwire.OpenDBRewriting(e.dsn, func(s string) string { turns.Add(1); return s })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		check := func(name string, undone int32, program func(p *genrt.Pipeline)) {
			t.Helper()
			turns.Store(0)
			if err := k.tx(ctxT(t), db, nil, nil, func(p *genrt.Pipeline) error {
				program(p)
				return nil
			}); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			want := int32(1)
			if !e.maria && !e.tidb {
				want += undone
			}
			if got := turns.Load(); got != want {
				t.Errorf("%s: %d round trips, want %d", name, got, want)
			}
		}
		for _, undo := range [][]bool{
			{false, false, false, false}, {true, false, true, false}, {true, true, true, true},
		} {
			undone := int32(0)
			for _, u := range undo {
				if u {
					undone++
				}
			}
			check(fmt.Sprint(undo), undone, func(p *genrt.Pipeline) {
				for i, u := range undo {
					want := int64(1)
					if u {
						want = 0
					}
					tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, int64(1+i%3)).AssertRows(want) }).
						Else(func(p *genrt.Pipeline) { k.Upd(p, 1000, 3) })
				}
			})
		}
		check("nested, both undone", 2, func(p *genrt.Pipeline) {
			tryq(p, func(p *genrt.Pipeline) {
				k.Upd(p, 1, 1)
				tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, 2).AssertRows(0) })
				k.Upd(p, 1, 9).AssertRows(1)
			})
		})
	})
}

// The recorded leaves of a condition over a block keep their values across INSERTs queued between them and the If
// (see TestCompoundConditionLeavesAcrossInserts), for every number of INSERTs before the block.
func TestTryBlockConditionLeavesAcrossInserts(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		t.Parallel()
		k := newKVTable(t, plain)
		run := func(db *sql.DB, inserts int) string {
			if _, err := plain.Exec("DELETE FROM " + k.table + " WHERE id >= 4"); err != nil {
				t.Fatal(err)
			}
			if _, err := plain.Exec("UPDATE " + k.table + " SET v = id*10"); err != nil {
				t.Fatal(err)
			}
			var chain *genrt.IfChain[*genrt.Pipeline]
			err := k.tx(ctxT(t), db, nil, nil, func(p *genrt.Pipeline) error {
				a := k.Upd(p, 1, 1) // found
				for j := range int64(inserts) {
					k.Ins(p, 4+j, 7) // operations 1..inserts record their generated keys
				}
				c := k.Upd(p, 1, 9) // not found
				b := tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, 2).AssertRows(int64(inserts % 2)) })
				for j := range int64(3) {
					k.Ins(p, 8+j, 7)
				}
				chain = ifp(p, a.Found().And(c.NotFound()).And(b.Committed().Or(a.RowsEq(1))),
					func(p *genrt.Pipeline) { k.Upd(p, 1000, 3) })
				return nil
			})
			return fmt.Sprintf("err=%v taken=%v rows=%v", err, chain.Taken(0), k.rows(t, plain))
		}
		for inserts := range 5 {
			if w, s := run(db, inserts), run(plain, inserts); w != s {
				t.Errorf("%d INSERTs: single round trip %s\nsequential %s", inserts, w, s)
			}
		}
	})
}

// The end of a block that MySQL undoes in a second round trip is recognised whatever language the session's messages
// are in (lc_messages, here set in the DSN) and whatever character set it gets them in: the messages of some quote more
// text than the fragment that the server could not parse, and put it elsewhere, and a message is cut at 512 bytes,
// which a Russian one nearly reaches when the results' character set has no Cyrillic and every letter is escaped.
func TestTryBlocksInEveryMessageLanguage(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, _, plain *sql.DB) {
		t.Parallel()
		if e.maria || e.tidb {
			t.Skip("one round trip: the server prepares ROLLBACK TO SAVEPOINT")
		}
		k := newKVTable(t, plain)
		sep := "?"
		if strings.Contains(e.dsn, "?") {
			sep = "&"
		}
		// a locale of every language MySQL has error messages in (none selects its norwegian-ny)
		langs := strings.Fields("bg_BG cs_CZ da_DK de_DE el_GR en_US es_ES et_EE fr_FR hu_HU it_IT ja_JP ko_KR nl_NL " +
			"no_NO pl_PL pt_PT ro_RO ru_RU sk_SK sr_RS sv_SE uk_UA")
		for _, lang := range langs {
			t.Run(lang, func(t *testing.T) {
				t.Parallel() // a connection each, none of which writes anything
				var turns atomic.Int32
				// results in ascii: every letter beyond it is escaped, so the message is as long as it can be
				dsn := e.dsn + sep + "lc_messages=%27" + lang + "%27&character_set_results=ascii"
				db, err := mysqlwire.OpenDBRewriting(dsn, func(s string) string { turns.Add(1); return s })
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				var b *genrt.Try[*genrt.Pipeline]
				err = k.tx(ctxT(t), db, nil, nil, func(p *genrt.Pipeline) error {
					b = tryq(p, func(p *genrt.Pipeline) { k.Upd(p, 1, 9).AssertRows(1) }) // not found: undone
					return nil
				})
				if err != nil || !errors.Is(b.Err(), sqlgen.ErrRolledBack) || turns.Load() != 2 {
					t.Errorf("err = %v, block %v, %d round trips; want the block undone in 2",
						err, b.Err(), turns.Load())
				}
			})
		}
	})
}
