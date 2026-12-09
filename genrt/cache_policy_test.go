package genrt

// What makes the statement cache worth having: it stays within its bounds, keeps the statements that are hot
// against passing ones, follows a workload that moves, and never makes a transaction wait for a connection.

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// policyCache is a cache that holds one prepared statement and one other variant per shard, with two
// statements of the same shard to compete for them.
type policyCache struct {
	t    *testing.T
	c    *StmtCache
	run  func(key VariantKey, slot *atomic.Pointer[ManagedStmt])
	a, b VariantKey
}

func newPolicyCache(t *testing.T) *policyCache {
	c := NewStmtCache(WithMaxPreparedStmts(numCacheShards), WithMaxSQLVariants(numCacheShards))
	t.Cleanup(func() { _ = c.Close() })
	db := newMockDB(t, &mockDriverConfig{})
	desc := staticExecDesc(1, "t")
	f := &policyCache{t: t, c: c}
	f.a, f.b = sameShardKeys(t)
	f.run = func(key VariantKey, slot *atomic.Pointer[ManagedStmt]) {
		t.Helper()
		ms, _, _, err := c.resolve(context.Background(), db, nil, true, key, 1, 0, 0, slot, DialectDollar, desc,
			&RenderInput{})
		if err == nil {
			err = ms.Release()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f *policyCache) times(n int, key VariantKey, slot *atomic.Pointer[ManagedStmt]) {
	for range n {
		f.run(key, slot)
	}
}

func (f *policyCache) prepared(key VariantKey) bool {
	return f.c.LookupState(key, "") == StatePrepared
}

func TestCachePolicy(t *testing.T) {
	t.Parallel()
	t.Run("a passing statement does not evict a hot one", func(t *testing.T) {
		t.Parallel()
		f := newPolicyCache(t)
		f.times(12, f.a, nil)                             // counted: calls through a fast slot are not
		f.times(int(defaultPromoteThreshold)+1, f.b, nil) // enough to be promoted into a free place
		if !f.prepared(f.a) || f.prepared(f.b) {
			t.Fatalf("hot prepared %v, passing prepared %v: %+v", f.prepared(f.a), f.prepared(f.b), f.c.Stats())
		}
	})

	t.Run("a statement that becomes hotter takes the place", func(t *testing.T) {
		t.Parallel()
		f := newPolicyCache(t)
		var slot atomic.Pointer[ManagedStmt]
		f.times(6, f.a, &slot)
		if slot.Load() == nil {
			t.Fatal("no statement in the fast slot")
		}
		f.times(10, f.b, nil)
		if f.prepared(f.a) || !f.prepared(f.b) {
			t.Fatalf("old prepared %v, new prepared %v: %+v", f.prepared(f.a), f.prepared(f.b), f.c.Stats())
		}
		if slot.Load() != nil {
			t.Fatal("the fast slot still holds the demoted statement")
		}
		if st := f.c.Stats(); st.Demotions != 1 || st.ActivePrepared != 1 {
			t.Fatalf("%+v", st)
		}
		verifyCacheInvariants(t, f.c)
	})

	t.Run("old popularity fades", func(t *testing.T) {
		t.Parallel()
		f := newPolicyCache(t)
		f.times(40, f.a, nil)   // as popular as the sketch can count
		f.times(1200, f.b, nil) // the workload moves on, past the sketch's sample window
		if !f.prepared(f.b) {
			t.Fatalf("the statement in use was never prepared: %+v", f.c.Stats())
		}
	})

	// A transaction holds a connection of the pool: preparing on the pool while holding it would wait for a
	// connection that, on a full pool, only the transaction itself can free. The statement runs as text and is
	// prepared once a connection is free, then hit by the transactions after it. A pool without a limit never
	// makes anyone wait: the statement is prepared at once. A pool of one connection runs it as text.
	for _, tc := range []struct {
		name  string
		conns int
		held  int // connections held by others (a transaction of the caller's)
	}{
		{"a pool without a limit", 0, 3},
		{"the only connection", 1, 0},
		{"the last free connection", 2, 1},
		{"a full pool of many", 4, 3},
	} {
		promotes := tc.conns != 1
		t.Run("a transaction on "+tc.name+" never waits for another", func(t *testing.T) {
			t.Parallel()
			c := NewStmtCache(withPromoteThreshold(1)) // promotion on first use
			t.Cleanup(func() { _ = c.Close() })
			cfg := &mockDriverConfig{}
			db := newMockDB(t, cfg)
			db.SetMaxOpenConns(tc.conns)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second) // only reached on a deadlock
			defer cancel()
			for range tc.held {
				other, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = other.Rollback() }()
			}
			key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
			resolveInTx := func() (*ManagedStmt, string) {
				t.Helper()
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				txc := NewTxStmtCache(tx)
				ms, text, _, err := c.resolve(ctx, db, txc, true, key, 1, 0, 0, nil, DialectDollar, desc,
					&RenderInput{})
				if err != nil {
					t.Fatal(err)
				}
				_ = txc.Close()
				_ = tx.Rollback()
				awaitPrepares(c) // the transaction gave its connection back: the prepare got one
				return ms, text
			}
			if ms, text := resolveInTx(); (ms != nil) != (tc.conns == 0) || (ms == nil) == (text == "") {
				t.Fatalf("holding the connection: statement %v, text %q", ms, text)
			} else {
				_ = ms.Release()
			}
			if got := cfg.prepareCalls.Load(); got != map[bool]int64{true: 1}[promotes] {
				t.Fatalf("prepared %d times", got)
			}
			ms, _ := resolveInTx()
			if (ms != nil) != promotes {
				t.Fatalf("the next transaction: statement %v, %+v", ms, c.Stats())
			}
			_ = ms.Release()
			if st, n := c.Stats(), map[bool]uint64{true: 1}[promotes]; st.Promotions != n || st.PreparedHits != n {
				t.Fatalf("%+v", st)
			}
			verifyCacheInvariants(t, c)
			if _ = c.Close(); cfg.openStmts.Load() != 0 { // no reference was left behind
				t.Fatalf("%d statements left open", cfg.openStmts.Load())
			}
		})
	}
}

// awaitPrepares waits for the background prepares of c that earlier calls started.
func awaitPrepares(c *StmtCache) { c.background.Wait() }

// A prepare in the background, which waits for the connection its transaction holds: at most one per shard
// waits at a time, it outlives the call that started it but not its timeout, a failed one leaves the statement
// to the next try, and Close cancels it and waits for it.
func TestBackgroundPrepare(t *testing.T) {
	t.Parallel()
	a, sameShard := sameShardKeys(t)
	otherShard := MakeVariantKey(3, 0, 0, 0, 1)
	for cand := uint64(2); otherShard.hash()&(numCacheShards-1) == a.hash()&(numCacheShards-1); cand++ {
		otherShard = MakeVariantKey(3, 0, 0, 0, cand)
	}
	keys := []VariantKey{a, sameShard, otherShard}
	// inTx resolves keys in a transaction on the last free connection, runs beforeEnd, then ends it and awaits
	// the prepares.
	inTx := func(t *testing.T, c *StmtCache, db *sql.DB, beforeEnd func()) {
		t.Helper()
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txc := NewTxStmtCache(tx)
		ctx, cancel := context.WithCancel(context.Background())
		for i, key := range keys {
			id := uint32(i + 1)
			ms, text, _, err := c.resolve(ctx, db, txc, true, key, id, 0, 0, nil, DialectDollar,
				staticExecDesc(id, "t"), &RenderInput{})
			if err != nil || (ms == nil) == (text == "") {
				t.Fatalf("key %d: statement %v, text %q, %v", i, ms, text, err)
			}
			_ = ms.Release() // a statement prepared for an earlier transaction
		}
		cancel() // the call is over: its prepares go on
		beforeEnd()
		_ = txc.Close()
		_ = tx.Rollback()
		awaitPrepares(c)
	}
	setup := func(t *testing.T) (*StmtCache, *sql.DB, *mockDriverConfig) {
		c := NewStmtCache(withPromoteThreshold(1))
		t.Cleanup(func() { _ = c.Close() })
		cfg := &mockDriverConfig{}
		db := newMockDB(t, cfg)
		db.SetMaxOpenConns(2)
		other, err := db.Begin() // takes the other connection for the whole test
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = other.Rollback() })
		return c, db, cfg
	}

	// startOne resolves a in a transaction and ends it, which leaves its prepare to the background.
	startOne := func(t *testing.T, c *StmtCache, db *sql.DB) {
		t.Helper()
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txc := NewTxStmtCache(tx)
		_, text, _, err := c.resolve(context.Background(), db, txc, true, a, 1, 0, 0, nil, DialectDollar,
			staticExecDesc(1, "t"), &RenderInput{})
		if err != nil || text == "" {
			t.Fatal(text, err)
		}
		_ = txc.Close()
		_ = tx.Rollback()
	}

	t.Run("one per shard", func(t *testing.T) {
		t.Parallel()
		c, db, cfg := setup(t)
		inTx(t, c, db, func() {})
		st := c.Stats()
		if cfg.prepareCalls.Load() != 2 || st.Promotions != 2 || st.ActivePrepared != 2 || st.PreparedHits != 0 {
			t.Fatalf("%d prepares, %+v", cfg.prepareCalls.Load(), st)
		}
		inTx(t, c, db, func() {}) // the shard is free again: the statement that waited its turn is prepared now
		if st = c.Stats(); cfg.prepareCalls.Load() != 3 || st.Promotions != 3 || st.ActivePrepared != 3 || st.PreparedHits != 2 {
			t.Fatalf("%d prepares, %+v", cfg.prepareCalls.Load(), st)
		}
		verifyCacheInvariants(t, c)
	})

	t.Run("a failed prepare is tried again", func(t *testing.T) {
		t.Parallel()
		c, db, cfg := setup(t)
		inTx(t, c, db, func() { cfg.mu.Lock(); cfg.failPrepare = errors.New("prepare refused"); cfg.mu.Unlock() })
		if st := c.Stats(); cfg.prepareCalls.Load() != 2 || st.Promotions != 0 || st.ActivePrepared != 0 {
			t.Fatalf("%d prepares, %+v", cfg.prepareCalls.Load(), st)
		}
		cfg.failPrepare = nil
		inTx(t, c, db, func() {})
		if st := c.Stats(); cfg.prepareCalls.Load() != 4 || st.Promotions != 2 {
			t.Fatalf("%d prepares, %+v", cfg.prepareCalls.Load(), st)
		}
		verifyCacheInvariants(t, c)
	})

	t.Run("the wait for a connection is bounded", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			c, db, cfg := setup(t)
			start := time.Now()
			inTx(t, c, db, func() { awaitPrepares(c) }) // the connection never comes free meanwhile
			if waited := time.Since(start); waited != backgroundPrepareTimeout || cfg.prepareCalls.Load() != 0 {
				t.Fatalf("gave up after %v, %d prepares", waited, cfg.prepareCalls.Load())
			}
			inTx(t, c, db, func() {})
			if st := c.Stats(); st.Promotions != 2 {
				t.Fatalf("%+v", st)
			}
			verifyCacheInvariants(t, c)
		})
	})

	t.Run("Close cancels one waiting for a connection", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			c, db, cfg := setup(t)
			start := time.Now()
			inTx(t, c, db, func() { _ = c.Close() }) // the connection is not free: only Close ends the wait
			if st := c.Stats(); time.Since(start) != 0 || cfg.prepareCalls.Load() != 0 || st.Promotions != 0 {
				t.Fatalf("after %v: %d prepares, %+v", time.Since(start), cfg.prepareCalls.Load(), st)
			}
		})
	})

	t.Run("Close waits for one under way", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			c, db, cfg := setup(t)
			release := make(chan struct{})
			cfg.prepareHook = func(string) { <-release } // a driver that does not heed the cancellation
			startOne(t, c, db)
			synctest.Wait() // the prepare is in the driver
			var closed atomic.Bool
			go func() { _ = c.Close(); closed.Store(true) }()
			synctest.Wait()
			if closed.Load() {
				t.Fatal("Close returned with a prepare under way")
			}
			close(release)
			synctest.Wait()
			if !closed.Load() || cfg.prepareCalls.Load() != 1 || cfg.openStmts.Load() != 0 {
				t.Fatalf("closed %v, %d prepares, %d open", closed.Load(), cfg.prepareCalls.Load(),
					cfg.openStmts.Load())
			}
		})
	})

	t.Run("one whose statement goes stale meanwhile is closed", func(t *testing.T) {
		t.Parallel()
		c, db, cfg := setup(t)
		var sent []string // by the prepares of a, one at a time
		cfg.prepareHook = func(query string) {
			if sent = append(sent, query); len(sent) == 1 { // a schema change, reported to another call
				stale := staleErr{state: "0A000", msg: stalePlanMsg, Routine: pgRoutine("0A000")}
				c.replaceStale(nil, a, nil, query, stale, staticExecDesc(1, "t"), DialectDollar, &RenderInput{})
			}
		}
		startOne(t, c, db)
		awaitPrepares(c)
		if st := c.Stats(); len(sent) != 1 || cfg.openStmts.Load() != 0 || st.ActivePrepared != 0 {
			t.Fatalf("sent %q, %d open, %+v", sent, cfg.openStmts.Load(), st)
		}
		startOne(t, c, db) // the next call prepares the replacement
		awaitPrepares(c)
		if st := c.Stats(); len(sent) != 2 || !strings.Contains(sent[1], replanMarker) || st.ActivePrepared != 1 {
			t.Fatalf("sent %q, %+v", sent, st)
		}
		verifyCacheInvariants(t, c)
	})

	// A call that passed the cache's closed check before Close set it reaches tryPromoteLocked after: a prepare
	// started there would outlive Close.
	t.Run("a call that raced Close starts none", func(t *testing.T) {
		t.Parallel()
		c, db, cfg := setup(t)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txc := NewTxStmtCache(tx)
		_ = c.Close()
		sh := &c.shards[0]
		sh.mu.Lock()
		ms, text, _, err := c.tryPromoteLocked(context.Background(), db, txc, false, sh, 0,
			&cacheEntry{text: "SELECT 1"}, 1, 1, 0, 0, nil)
		_ = txc.Close()
		_ = tx.Rollback()
		awaitPrepares(c)
		if ms != nil || text != "SELECT 1" || err != nil || cfg.prepareCalls.Load() != 0 {
			t.Fatalf("statement %v, text %q, %v, %d prepares", ms, text, err, cfg.prepareCalls.Load())
		}
	})
}

// More concurrent transactions than the pool has connections, on a cold cache: each holds its connection idle
// and wants a statement prepared on the pool. Preparing it there within the call leaves every one waiting for a
// connection that only the others hold, until their context ends.
func TestColdCacheTransactionsDoNotDeadlockThePool(t *testing.T) {
	t.Parallel()
	const conns, txs = 8, 24
	type work = func(*TxStmtCache) error
	for name, inTx := range map[string]func(context.Context, *sql.DB, work) error{
		"InTx": func(ctx context.Context, db *sql.DB, fn work) error {
			return RunTxWithRetry(ctx, db, nil, nil, nil, nil, fn)
		},
		"caller-owned (WithTx)": func(ctx context.Context, db *sql.DB, fn work) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			if err := fn(NewTxStmtCache(tx)); err != nil {
				return err
			}
			return tx.Commit()
		},
		"generated autoTx": func(ctx context.Context, db *sql.DB, fn work) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			tc := NewTxStmtCache(tx)
			defer func() { _ = tc.Close(); _ = tx.Rollback() }()
			if err := fn(tc); err != nil {
				return err
			}
			return CommitTx(ctx, tx)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				cache := NewStmtCache(withPromoteThreshold(1))
				t.Cleanup(func() { _ = cache.Close() })
				db := newMockDB(t, &mockDriverConfig{})
				db.SetMaxOpenConns(conns)
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // only a deadlock gets there
				defer cancel()
				var holding atomic.Int32
				allHeld := make(chan struct{})
				var wg sync.WaitGroup
				for i := range txs {
					wg.Go(func() {
						if err := inTx(ctx, db, func(tc *TxStmtCache) error {
							if holding.Add(1) == conns {
								close(allHeld)
							}
							<-allHeld // every connection of the pool is held
							id := uint32(i + 1)
							_, err := cache.Exec(ctx, db, tc, true, MakeVariantKey(id, 0, 0, 0), id, 0, 0, nil,
								DialectDollar, staticExecDesc(id, "t"), &RenderInput{})
							return err
						}); err != nil {
							t.Errorf("transaction %d: %v", i, err)
						}
					})
				}
				wg.Wait()
			})
		})
	}
}
