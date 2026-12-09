package genrt

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
)

// segments is the reference model of one tier's segmented LRU: most recently used first in both segments.
type segments struct{ probation, protected []int }

// hit is a cache hit on entry i: it becomes the most recently used protected entry, and a protected segment
// grown past its capacity hands its least recently used entry back to probation. Without a protected segment
// the entry is only moved to the front of probation.
func (s *segments) hit(i, capacity int) {
	same := func(j int) bool { return i == j }
	s.probation = slices.DeleteFunc(s.probation, same)
	s.protected = slices.DeleteFunc(s.protected, same)
	if capacity == 0 {
		s.probation = slices.Insert(s.probation, 0, i)
		return
	}
	s.protected = slices.Insert(s.protected, 0, i)
	if last := len(s.protected) - 1; last >= capacity {
		s.probation = slices.Insert(s.probation, 0, s.protected[last])
		s.protected = s.protected[:last]
	}
}

// Both tiers of a shard keep their entries in the order the segmented LRU model gives, whatever sequence of
// hits they see: what is demoted, and evicted after it, is decided by that order.
func TestPropertyCacheSegmentsFollowTheModel(t *testing.T) {
	t.Parallel()
	for _, tier := range []struct {
		name                 string
		probation, protected entryTier
		touch                func(*cacheShard, *cacheEntry)
		lists                func(*cacheShard) (probation, protected *entryList)
		setCapacity          func(*cacheShard, int)
	}{
		{"partial", tierPartialProb, tierPartialProt, (*cacheShard).touchPartialLocked,
			func(s *cacheShard) (*entryList, *entryList) { return &s.partialProb, &s.partialProt },
			func(s *cacheShard, n int) { s.maxPartialProt = n }},
		{"prepared", tierPreparedProb, tierPreparedProt, (*cacheShard).touchPreparedLocked,
			func(s *cacheShard) (*entryList, *entryList) { return &s.preparedProb, &s.preparedProt },
			func(s *cacheShard, n int) { s.maxPreparedProt = n }},
	} {
		t.Run(tier.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(11, 13))
			for run := range 500 {
				capacity, n := rng.IntN(4), 1+rng.IntN(6)
				shard := &cacheShard{}
				tier.setCapacity(shard, capacity)
				probation, protected := tier.lists(shard)
				entries := make([]*cacheEntry, n)
				var model segments
				for i := range entries {
					entries[i] = &cacheEntry{batchSize: i}
					probation.pushFront(entries[i], tier.probation)
					model.probation = slices.Insert(model.probation, 0, i)
				}
				var hits []int
				for range 30 {
					i := rng.IntN(n)
					hits = append(hits, i)
					tier.touch(shard, entries[i])
					model.hit(i, capacity)
					for _, seg := range []struct {
						list *entryList
						tier entryTier
						want []int
					}{{probation, tier.probation, model.probation}, {protected, tier.protected, model.protected}} {
						var got []int
						for e := seg.list.head; e != nil; e = e.next {
							if e.tier != seg.tier {
								t.Fatalf("run %d, hits %v: entry %d is in the list of tier %v but marked %v", run, hits, e.batchSize, seg.tier, e.tier)
							}
							got = append(got, e.batchSize)
						}
						if !slices.Equal(got, seg.want) || seg.list.len != len(seg.want) {
							t.Fatalf("run %d, capacity %d, hits %v: segment %v = %v (len %d), want %v", run, capacity, hits, seg.tier, got, seg.list.len, seg.want)
						}
					}
				}
			}
		})
	}
}

// Closing the cache empties the fast slots of the statements it prepared, those of variants keyed by their SQL
// too: a slot left filled would hand a closed statement to the next call through it.
func TestCloseEmptiesTheFastSlots(t *testing.T) {
	t.Parallel()
	for name, key := range map[string]VariantKey{"exact key": MakeVariantKey(7, 0, 0, 0), "keyed by SQL": MakeVariantKey(0, 0, 0, 0)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if key.isExact() != (name == "exact key") {
				t.Fatalf("isExact = %v", key.isExact())
			}
			c := NewStmtCache()
			db := newMockDB(t, &mockDriverConfig{})
			var slot atomic.Pointer[ManagedStmt]
			for i := 0; slot.Load() == nil; i++ {
				if i == 2*int(defaultPromoteThreshold) {
					t.Fatalf("no statement in the fast slot after %d calls: %+v", i, c.Stats())
				}
				ms, _, _, err := c.resolve(context.Background(), db, nil, true, key, 7, 0, 0, &slot, DialectDollar, staticExecDesc(7, "t"), &RenderInput{})
				if err == nil {
					err = ms.Release()
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if slot.Load() != nil {
				t.Fatal("the fast slot still holds a statement of the closed cache")
			}
		})
	}
}
