package rt

// What makes the statement cache worth having: it stays within its bounds, keeps the statements that are hot
// against passing ones, follows a workload that moves, and never makes a transaction wait for a connection.

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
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
		ms, _, err := c.Resolve(context.Background(), db, nil, true, key, 1, 0, 0, slot, DialectDollar, desc, &RenderInput{})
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
				txc := newPrivateTxStmtCache(tx) // a transaction the runtime ends
				ms, text, err := c.Resolve(ctx, db, txc, true, key, 1, 0, 0, nil, DialectDollar, desc, &RenderInput{})
				if err != nil {
					t.Fatal(err)
				}
				_ = txc.Close()
				_ = tx.Rollback()
				txc.awaitPromotions() // the transaction gave its connection back: the promotion got one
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

// A promotion in the background, which waits for the connection its transaction holds: at most one per shard
// waits at a time, a failed one leaves the statement to the next try, and one that ends after the cache was
// closed keeps nothing.
func TestBackgroundPromotion(t *testing.T) {
	t.Parallel()
	a, sameShard := sameShardKeys(t)
	otherShard := MakeVariantKey(3, 0, 0, 0, 1)
	for cand := uint64(2); otherShard.hash()&(numCacheShards-1) == a.hash()&(numCacheShards-1); cand++ {
		otherShard = MakeVariantKey(3, 0, 0, 0, cand)
	}
	keys := []VariantKey{a, sameShard, otherShard}
	// inTx resolves keys in a transaction on the last free connection, then ends it and awaits its promotions.
	inTx := func(t *testing.T, c *StmtCache, db *sql.DB, beforeEnd func()) {
		t.Helper()
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txc := newPrivateTxStmtCache(tx)
		for i, key := range keys {
			id := uint32(i + 1)
			ms, text, err := c.Resolve(context.Background(), db, txc, true, key, id, 0, 0, nil, DialectDollar,
				staticExecDesc(id, "t"), &RenderInput{})
			if err != nil || (ms == nil) == (text == "") {
				t.Fatalf("key %d: statement %v, text %q, %v", i, ms, text, err)
			}
			_ = ms.Release() // a statement prepared by an earlier transaction
		}
		beforeEnd()
		_ = txc.Close()
		_ = tx.Rollback()
		txc.awaitPromotions()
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

	t.Run("a failed promotion is tried again", func(t *testing.T) {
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

	t.Run("a transaction of the caller's promotes nothing", func(t *testing.T) {
		t.Parallel()
		c, db, cfg := setup(t)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txc := NewTxStmtCache(tx) // nobody would await a promotion: the caller ends tx
		for range 3 {
			ms, text, err := c.Resolve(context.Background(), db, txc, true, a, 1, 0, 0, nil, DialectDollar,
				staticExecDesc(1, "t"), &RenderInput{})
			if err != nil || ms != nil || text == "" {
				t.Fatalf("statement %v, text %q, %v", ms, text, err)
			}
		}
		_ = txc.Close()
		_ = tx.Rollback()
		txc.awaitPromotions()
		if st := c.Stats(); cfg.prepareCalls.Load() != 0 || st.Promotions != 0 {
			t.Fatalf("%d prepares, %+v", cfg.prepareCalls.Load(), st)
		}
		// outside the transaction the statement, hot by now, is prepared at once
		ms, _, err := c.Resolve(context.Background(), db, nil, true, a, 1, 0, 0, nil, DialectDollar,
			staticExecDesc(1, "t"), &RenderInput{})
		if err != nil || ms == nil {
			t.Fatalf("statement %v, %v", ms, err)
		}
		_ = ms.Release()
	})

	t.Run("the cache closed meanwhile", func(t *testing.T) {
		t.Parallel()
		c, db, cfg := setup(t)
		inTx(t, c, db, func() { _ = c.Close() })
		if st := c.Stats(); cfg.prepareCalls.Load() != 2 || st.Promotions != 0 || cfg.openStmts.Load() != 0 {
			t.Fatalf("%d prepares, %d open, %+v", cfg.prepareCalls.Load(), cfg.openStmts.Load(), st)
		}
	})
}
