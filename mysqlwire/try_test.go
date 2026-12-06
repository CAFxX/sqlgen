package mysqlwire_test

// Try blocks on the real engines, with a statement of the blocks made to fail: the counterpart of the integration
// module's TestRealEngineTryWireFaults for pgxwire.

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/mysqlwire"
	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

var errTryStop = errors.New("stop")

func tryq(p *rt.Pipeline, fn func(*rt.Pipeline)) *rt.Try[*rt.Pipeline] {
	return rt.QueueTry(p, fn, func(h *rt.Pipeline) *rt.Pipeline { return h })
}

// tryPrograms have blocks of every shape: a caught failed assertion, one that holds, an Abort, with and without an
// Else, nested, in If arms, around result sets, and outcomes read after them. Each runs on the rows at+1, at+2,
// at+3 (at+9 is none).
var tryPrograms = []func(k *kv, p *rt.Pipeline, at int64){
	func(k *kv, p *rt.Pipeline, at int64) {
		k.Upd(p, 1, at+1)
		b := tryq(p, func(p *rt.Pipeline) {
			k.Upd(p, 1, at+2)
			k.Upd(p, 1, at+9).AssertRows(1)
		}).Else(func(p *rt.Pipeline) { k.Upd(p, 10, at+3) })
		tryq(p, func(p *rt.Pipeline) { k.Upd(p, 2, at+2).AssertRows(1) }).Else(func(p *rt.Pipeline) { k.Upd(p, 20, at+3) })
		ifp(p, b.RolledBack(), func(p *rt.Pipeline) { k.Upd(p, 100, at+1) })
	},
	func(k *kv, p *rt.Pipeline, at int64) {
		var inner *rt.Try[*rt.Pipeline]
		outer := tryq(p, func(p *rt.Pipeline) {
			k.Upd(p, 1, at+1)
			inner = tryq(p, func(p *rt.Pipeline) { k.Upd(p, 1, at+2).AssertRows(0) }).Else(func(p *rt.Pipeline) { k.Upd(p, 1, at+3) })
			tryq(p, func(p *rt.Pipeline) { k.Upd(p, 1, at+2) })
			k.Upd(p, 1, at+9).AssertRows(1)
		}).Else(func(p *rt.Pipeline) { k.Upd(p, 50, at+3) })
		ifp(p, outer.RolledBack(), func(p *rt.Pipeline) { k.Upd(p, 7, at+1) })
		tryq(p, func(p *rt.Pipeline) {
			k.Upd(p, 1, at+2)
			inner = tryq(p, func(p *rt.Pipeline) { k.Upd(p, 1, at+1) }).Else(func(p *rt.Pipeline) { k.Upd(p, 1, at+3) })
			ifp(p, inner.Committed(), func(p *rt.Pipeline) { k.Upd(p, 1000, at+3) })
		})
	},
	func(k *kv, p *rt.Pipeline, at int64) { // blocks in both arms of an If, and Aborts behind a condition
		hit, miss := k.Upd(p, 1, at+1), k.Upd(p, 1, at+9)
		ifp(p, miss.Found(), func(p *rt.Pipeline) {
			tryq(p, func(p *rt.Pipeline) { k.Upd(p, 100, at+2) }).Else(func(p *rt.Pipeline) { k.Upd(p, 100, at+3) })
		}).Else(func(p *rt.Pipeline) {
			b := tryq(p, func(p *rt.Pipeline) {
				k.Upd(p, 1, at+2)
				ifp(p, hit.Found(), func(p *rt.Pipeline) { p.Abort(errTryStop) })
			}).Else(func(p *rt.Pipeline) { k.Upd(p, 1, at+3) })
			tryq(p, func(p *rt.Pipeline) {
				ifp(p, miss.Found(), func(p *rt.Pipeline) { p.Abort(errTryStop) })
				k.Upd(p, 2, at+3)
			})
			ifp(p, b.RolledBack(), func(p *rt.Pipeline) { k.Upd(p, 1000, at+1) })
		})
	},
	func(k *kv, p *rt.Pipeline, at int64) { // result sets before, in and after blocks that are rolled back
		k.Get(p, at+1)
		tryq(p, func(p *rt.Pipeline) {
			k.Get(p, at+2)
			k.Upd(p, 1, at+2)
			k.Get(p, at+9).AssertFound()
		}).Else(func(p *rt.Pipeline) { k.Get(p, at+3) })
		tryq(p, func(p *rt.Pipeline) {
			k.Upd(p, 3, at+3)
			p.Abort(errTryStop)
		})
		k.Get(p, at+2)
	},
}

// A tryFault makes the statement number at (counted over every round trip) among those the blocks add fail.
type tryFault struct {
	mu        sync.Mutex
	at, sites int
}

// tryStmtRe matches the statements of the blocks; a PREPARE, EXECUTE or DEALLOCATE behind the end of a block is
// one too, and so is every SET @sqlgen_p=-1 but the one that begins the batch.
var tryStmtRe = regexp.MustCompile(`^(SET @sqlgen_[tu]\d+=|SET @sqlgen_q=IF\(@sqlgen_t|((RELEASE |ROLLBACK TO )?SAVEPOINT sqlgen_sp_t\d+b)$)`)

func (f *tryFault) rewrite(text string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	stmts := strings.Split(text, ";")
	end := false // behind the SET @sqlgen_q of the end of a block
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
		if !site {
			continue
		}
		if f.sites == f.at {
			stmts[i] = "SELECT sqlgen_fault FROM sqlgen_fault_none"
		}
		f.sites++
	}
	return strings.Join(stmts, ";")
}

// tryFaultRun runs program on the rows at+1..at+3 and returns their values after it, and the pipeline's error.
func tryFaultRun(t *testing.T, k *kv, plain, db *sql.DB, program func(*kv, *rt.Pipeline, int64), at int64, flush bool) (string, error) {
	t.Helper()
	ctx := ctxT(t)
	if _, err := plain.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, v) VALUES (%d, 10), (%d, 60), (%d, 20)", k.table, at+1, at+2, at+3)); err != nil {
		t.Fatal(err)
	}
	var err error
	if flush {
		err = k.flush(ctx, db, func(p *rt.Pipeline) { program(k, p, at) })
	} else {
		err = k.tx(ctx, db, nil, nil, func(p *rt.Pipeline) error { program(k, p, at); return nil })
	}
	var v string
	if qerr := plain.QueryRowContext(ctx, fmt.Sprintf("SELECT GROUP_CONCAT(v ORDER BY id) FROM %s WHERE id > %d AND id < %d", k.table, at, at+10)).Scan(&v); qerr != nil {
		t.Fatal(qerr)
	}
	return v, err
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
	set := func(n int) (sites int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		sites, f.at, f.sites = f.sites, n, 0
		return sites
	}
	for pi, program := range tryPrograms {
		for _, flush := range []bool{false, true} {
			name := fmt.Sprintf("program %d, flush %v", pi, flush)
			want, err := tryFaultRun(t, k, plain, plain, program, at.Add(10), flush)
			if err != nil {
				t.Fatalf("%s: sequentially: %v", name, err)
			}
			set(-1)
			if got, err := tryFaultRun(t, k, plain, db, program, at.Add(10), flush); err != nil || got != want {
				t.Fatalf("%s, no fault: %v, %s, want %s", name, err, got, want)
			}
			sites := set(-1)
			if sites == 0 { // rewrite sees only the batches of the single-round-trip path
				t.Fatalf("%s did not run in one batch", name)
			}
			for i := lane; i < sites; i += tryLanes {
				set(i)
				got, err := tryFaultRun(t, k, plain, db, program, at.Add(10), flush)
				switch {
				case err == nil && got != want:
					t.Errorf("%s, statement %d of %d, not reached: %s, want %s", name, i, sites, got, want)
				case err == nil:
					skipped++
				case !strings.Contains(err.Error(), "sqlgen_fault"):
					t.Errorf("%s, statement %d of %d: the pipeline failed with %v, not with the failure", name, i, sites, err)
				case got != "10,60,20":
					t.Errorf("%s, statement %d of %d: %v, and the database holds %s", name, i, sites, err, got)
				case errors.Is(err, runtime.ErrCommittedResultUnreadable):
					t.Errorf("%s, statement %d of %d: %v says the transaction committed", name, i, sites, err)
				default:
					fired++
					companionClean(t, e, db)
				}
			}
		}
	}
	return fired, skipped
}
