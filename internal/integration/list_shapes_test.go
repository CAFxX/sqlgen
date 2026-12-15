package integration

// An IN list is padded to a power of two (genrt.PadLen), so the lengths a statement is called with share a few
// statements: on the server (PostgreSQL's in-band named statements, MySQL's prepared ones) and in network turns
// (a new statement costs MySQL an extra turn on each of its first calls).

import (
	"context"
	"database/sql"
	"math/bits"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

func TestRealEngineListLengthsShareStatements(t *testing.T) {
	t.Parallel()
	const maxLen, calls = 64, 192 // every length 1..maxLen three times
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		seedItems(t, db)
		ctx := ctxT(t)
		var wdb *sql.DB
		var turns *atomic.Int64
		var byIDs func(ctx context.Context, ids []int64) (int, error)
		var stats func() sqlgen.CacheStats
		if e.isPG() {
			wdb, turns = countingDB(t, e.dsn, true)
			q := pgq.New(wdb)
			byIDs = func(ctx context.Context, ids []int64) (int, error) {
				r, err := q.ItemsByIDs(ctx, ids)
				return len(r), err
			}
			stats = q.CacheStats
		} else {
			wdb, turns = myOpenCounted(t, e.dsn, true, nil)
			q := myq.New(wdb)
			byIDs = func(ctx context.Context, ids []int64) (int, error) {
				r, err := q.ItemsByIDs(ctx, ids)
				return len(r), err
			}
			stats = q.CacheStats
		}
		ids := make([]int64, maxLen)
		for i := range ids {
			ids[i] = int64(i + 1)
		}
		got := measure(t, wdb, turns, func() {
			for i := range calls {
				n := i%maxLen + 1
				rows, err := byIDs(ctx, ids[:n])
				if err != nil {
					t.Fatalf("ItemsByIDs(%d ids): %v", n, err)
				}
				if want := min(n, 4); rows != want {
					t.Fatalf("ItemsByIDs(%d ids): %d rows, want %d", n, rows, want)
				}
			}
		})
		s := stats()
		shapes := uint64(bits.Len(maxLen-1)) + 1 // 1, 2, 4, ..., maxLen
		t.Logf("%s: %d calls of lengths 1..%d: %d turns, %d statements, %d prepared in-band",
			e.name, calls, maxLen, got, s.Misses, s.InbandPrepares)
		if s.Misses > shapes {
			t.Errorf("%d lengths rendered %d statements, want at most %d (one per power of two)",
				maxLen, s.Misses, shapes)
		}
		if s.InbandPrepares > shapes*2 { // a statement is prepared once per connection: measure warms two
			t.Errorf("%d statements prepared in-band, want at most %d", s.InbandPrepares, shapes*2)
		}
		if limit := int64(calls) + 2*int64(shapes); got > limit {
			t.Errorf("%d calls took %d turns, want at most %d (one each, two more per statement)", calls, got, limit)
		}
	})
}
