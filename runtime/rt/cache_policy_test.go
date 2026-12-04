package rt

// What makes the statement cache worth having: it stays within its bounds, keeps the statements that are hot
// against passing ones, follows a workload that moves, and never makes a transaction wait for a connection.

import (
	"context"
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

	t.Run("a transaction on the only connection never prepares", func(t *testing.T) {
		t.Parallel()
		c := NewStmtCache(withPromoteThreshold(1)) // promotion on first use
		t.Cleanup(func() { _ = c.Close() })
		db := newMockDB(t, &mockDriverConfig{})
		db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second) // only reached on a deadlock
		defer cancel()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		tc := NewTxStmtCache(tx)
		defer func() { _ = tc.Close() }()
		for i := range 3 { // unseen, then seen
			ms, text, err := c.Resolve(ctx, db, tc, true, MakeVariantKey(1, 0, 0, 0), 1, 0, 0, nil, DialectDollar, staticExecDesc(1, "t"), &RenderInput{})
			if err != nil || ms != nil || text == "" {
				t.Fatalf("call %d: statement %v, text %q, %v", i, ms, text, err)
			}
		}
	})
}
