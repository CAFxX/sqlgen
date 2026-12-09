package genrt

import (
	"context"
	"fmt"
	"testing"
)

// Driver error types the runtime reads by reflection need not be structs.
type textStateError string

func (e textStateError) Error() string  { return string(e) }
func (textStateError) SQLState() string { return "26000" }

type numberStateError int

func (numberStateError) Error() string     { return "numbered" }
func (*numberStateError) SQLState() string { return "26000" }

// An error that carries the SQLSTATE of a stale statement but has no fields to read, whatever its kind, says
// the statement is stale and proves nothing about whether it ran.
func TestStaleStatementOfAnErrorWithoutFields(t *testing.T) {
	t.Parallel()
	var nilPointer *numberStateError
	for _, err := range []error{textStateError("gone"), new(numberStateError), nilPointer} {
		if stale, unexecuted := staleStatement(err); !stale || unexecuted {
			t.Errorf("%T: stale = %v, unexecuted = %v; want true, false", err, stale, unexecuted)
		}
		for _, field := range []string{"Routine", "Where"} {
			if got := errorField(err, field); got != "" {
				t.Errorf("%T: field %s = %q", err, field, got)
			}
		}
	}
}

// A variant keeps its replacement text when the shard forgets which statements it replaced (the map is bounded
// and emptied when full): a caller that comes late with the failure of the old text is handed that replacement,
// not yet another one.
func TestStaleVariantKeepsItsReplacementWhenTheShardForgets(t *testing.T) {
	t.Parallel()
	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	db := newMockDB(t, &mockDriverConfig{})
	failure := staleErr{state: "26000", msg: "gone", Routine: pgRoutine("26000")}
	desc := staticExecDesc(1, "t")
	key := MakeVariantKey(1, 0, 0, 0)
	ms, original, _, err := c.resolve(context.Background(), db, nil, false, key, 1, 0, 0, nil, DialectDollar, desc, &RenderInput{})
	if err != nil {
		t.Fatal(err)
	}
	if err := ms.Release(); err != nil {
		t.Fatal(err)
	}
	replacement, again := c.replaceStale(nil, key, nil, original, failure, desc, DialectDollar, &RenderInput{})
	if !again || replacement == original {
		t.Fatalf("replacement = %q, run again = %v", replacement, again)
	}

	// other statements of the same shard go stale until it forgets this one
	shard := &c.shards[key.hash()&(numCacheShards-1)]
	forgotten := func() bool {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		return shard.textLocked(original) == original
	}
	for id := uint32(2); !forgotten(); id++ {
		if id > 100*maxReplaced*numCacheShards {
			t.Fatal("the shard never forgot a replaced statement")
		}
		other := MakeVariantKey(id, 0, 0, 0)
		if other.hash()&(numCacheShards-1) != key.hash()&(numCacheShards-1) {
			continue
		}
		d := staticExecDesc(id, fmt.Sprintf("t%d", id))
		c.replaceStale(nil, other, nil, BuildComposedSQL(d, &RenderInput{}, DialectDollar), failure, d, DialectDollar, &RenderInput{})
	}

	if late, _ := c.replaceStale(nil, key, nil, original, failure, desc, DialectDollar, &RenderInput{}); late != replacement {
		t.Fatalf("a late caller got %q, want the replacement %q", late, replacement)
	}
}
