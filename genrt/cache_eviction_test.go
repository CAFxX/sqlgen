package genrt

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// partialTier is the reference model of a shard's tier of rendered texts: the segmented LRU of segments, and
// the length of each resident text.
type partialTier struct {
	segments
	length                                 map[int]int
	maxEntries, maxBytes, protectedEntries int
}

func (m *partialTier) bytes() (n int) {
	for _, l := range m.length {
		n += l
	}
	return n
}

// makeRoom evicts, least recently used first and probation before protected, until a text of the given length
// fits both bounds.
func (m *partialTier) makeRoom(length int) {
	for len(m.length) >= m.maxEntries || m.bytes()+length > m.maxBytes {
		l := &m.probation
		if len(*l) == 0 {
			l = &m.protected
		}
		if len(*l) == 0 {
			return
		}
		delete(m.length, (*l)[len(*l)-1])
		*l = (*l)[:len(*l)-1]
	}
}

// The tier of rendered texts keeps within its bounds on entries and bytes, whatever is admitted into it, hit
// in it or demoted to it from the prepared tier, and evicts only as much as the newcomer needs.
func TestPropertyPartialTierEvictsOnlyWhatTheNewcomerNeeds(t *testing.T) {
	t.Parallel()
	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	rng := rand.New(rand.NewPCG(97, 101))
	for run := range 1500 {
		m := &partialTier{length: map[int]int{}, maxEntries: 1 + rng.IntN(5), maxBytes: 4 + rng.IntN(20)}
		m.protectedEntries = rng.IntN(m.maxEntries)
		sh := &cacheShard{byKey: map[VariantKey]*cacheEntry{}, bySQL: map[string]*cacheEntry{},
			maxPartial: m.maxEntries, maxPartialBytes: m.maxBytes, maxPartialProt: m.protectedEntries}
		entries := map[int]*cacheEntry{} // the resident ones
		var history []string
		for id := range 25 {
			length := 1 + rng.IntN(8)
			sqlStr := strings.Repeat("x", length)
			key := MakeVariantKey(uint32(id+1), 0, 0, 0)
			resident := append(slices.Clone(m.probation), m.protected...)
			switch op := rng.IntN(3); {
			case op == 0 && len(resident) > 0:
				i := resident[rng.IntN(len(resident))]
				history = append(history, fmt.Sprintf("hit %d", i))
				sh.touchPartialLocked(entries[i])
				m.hit(i, m.protectedEntries)
			case op == 1:
				history = append(history, fmt.Sprintf("admit %d of %d bytes", id, length))
				e := sh.admitToTier1Locked(true, key, sqlStr, key.hash(), 255, uint32(id+1), 0, 0, nil, true)
				if length > m.maxBytes {
					if e != nil {
						t.Fatalf("run %d, %v: a text longer than the tier was admitted", run, history)
					}
					continue
				}
				if e == nil {
					t.Fatalf("run %d, %v: not admitted", run, history)
				}
				m.makeRoom(length)
				m.probation = slices.Insert(m.probation, 0, id)
				m.length[id] = length
				entries[id] = e
			default:
				history = append(history, fmt.Sprintf("demote %d of %d bytes", id, length))
				e := &cacheEntry{}
				sh.initEntry(e, true, key, sqlStr, key.hash(), uint32(id+1), 0, 0, nil)
				sh.insertMapLocked(e)
				sh.preparedProb.pushFront(e, tierPreparedProb)
				sh.demoteToPartialLocked(e, c)
				if length <= m.maxBytes {
					m.makeRoom(length)
					// a demoted statement was in use: it enters as one that was hit
					m.probation = slices.Insert(m.probation, 0, id)
					m.length[id] = length
					m.hit(id, m.protectedEntries)
					entries[id] = e
				}
			}
			for i := range entries {
				if _, ok := m.length[i]; !ok {
					delete(entries, i)
				}
			}
			for _, seg := range []struct {
				list *entryList
				want []int
			}{{&sh.partialProb, m.probation}, {&sh.partialProt, m.protected}} {
				var got, want []*cacheEntry
				for e := seg.list.head; e != nil; e = e.next {
					got = append(got, e)
				}
				for _, i := range seg.want {
					want = append(want, entries[i])
				}
				if !slices.Equal(got, want) {
					t.Fatalf("run %d, bounds %d entries (%d protected) and %d bytes, %v: a segment holds %d entries, want %v", run, m.maxEntries, m.protectedEntries, m.maxBytes, history, len(got), seg.want)
				}
			}
			if sh.partialBytes != m.bytes() || len(sh.byKey) != len(m.length) {
				t.Fatalf("run %d, %v: %d bytes and %d mapped entries, want %d and %d", run, history, sh.partialBytes, len(sh.byKey), m.bytes(), len(m.length))
			}
		}
	}
}

// A full tier admits a new text, unless it is forced to, only when it was asked for at least as often as the
// one it would evict.
func TestAdmissionIntoAFullTierGoesByFrequency(t *testing.T) {
	t.Parallel()
	for calls := range 8 {
		for newcomer := range uint8(8) {
			sh := &cacheShard{byKey: map[VariantKey]*cacheEntry{}, bySQL: map[string]*cacheEntry{}, maxPartial: 1, maxPartialBytes: 100}
			old, key := MakeVariantKey(1, 0, 0, 0), MakeVariantKey(2, 0, 0, 0)
			if sh.admitToTier1Locked(true, old, "old", old.hash(), 0, 1, 0, 0, nil, false) == nil {
				t.Fatal("an empty tier admits anything")
			}
			for range calls {
				sh.sketch.increment(old.hash())
			}
			resident := sh.sketch.estimate(old.hash())
			admitted := sh.admitToTier1Locked(true, key, "new", key.hash(), newcomer, 2, 0, 0, nil, false) != nil
			want := newcomer >= resident
			if admitted != want || (sh.byKey[old] == nil) != want || (sh.rejectedAdmits == 0) != want {
				t.Errorf("resident of frequency %d, newcomer %d: admitted %v, %d rejected", resident, newcomer, admitted, sh.rejectedAdmits)
			}
		}
	}
}
