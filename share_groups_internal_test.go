package sqlgen

import (
	"fmt"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// The parameters a statement of the $N dialect mentions more than once as scalars, its optional blocks
// included, are numbered in the order of their first mention (rt.Slot.Param); slices, the parameters
// mentioned once and every ? dialect are not.
func TestShareGroups(t *testing.T) {
	t.Parallel()
	const sql = "SELECT t.a:int64 FROM t WHERE t.x = :t:int64 AND t.y = :u:string {?F: AND t.z = :t} AND t.w = :u " +
		"AND t.v = :once:int64 AND t.s IN (:ids:[]int64) AND t.r IN (:ids)"
	for _, family := range []string{"postgres", "cockroachdb", "mysql", "mariadb", "sqlite"} {
		t.Run(family, func(t *testing.T) {
			t.Parallel()
			d := compiledDescriptor(t, family, sql)
			dollar := engineStyle[family] == rt.DialectDollar
			var got []uint8
			var walk func(d *rt.QueryDescriptor)
			walk = func(d *rt.QueryDescriptor) {
				for _, sl := range d.Slots {
					switch sl.Kind {
					case rt.SlotScalar:
						got = append(got, sl.Param)
					case rt.SlotSlice:
						if sl.Param != 0 {
							t.Errorf("a slice is numbered %d", sl.Param)
						}
					case rt.SlotOptBlock:
						walk(sl.Inner)
					}
				}
			}
			walk(d)
			want, shared := "[1 2 1 2 0]", uint8(2)
			if !dollar {
				want, shared = "[0 0 0 0 0]", 0
			}
			if fmt.Sprint(got) != want || d.SharedParams != shared {
				t.Fatalf("Param %v SharedParams %d, want %s %d", got, d.SharedParams, want, shared)
			}
		})
	}
}

// Beyond the runtime's 64 share groups a repeated parameter keeps one placeholder per mention.
func TestShareGroupsBound(t *testing.T) {
	t.Parallel()
	var where []string
	for i := range maxShareGroups + 3 {
		where = append(where, fmt.Sprintf("t.x = :p%d:int64 AND t.y = :p%d", i, i))
	}
	d := compiledDescriptor(t, "postgres", "SELECT t.a:int64 FROM t WHERE "+strings.Join(where, " AND "))
	if d.SharedParams != maxShareGroups {
		t.Fatalf("SharedParams = %d", d.SharedParams)
	}
	k := -1
	for _, sl := range d.Slots {
		if sl.Kind != rt.SlotScalar {
			continue
		}
		k++
		want := uint8(0)
		if k/2 < maxShareGroups {
			want = uint8(k/2 + 1)
		}
		if sl.Param != want {
			t.Fatalf("slot %d: Param %d, want %d", k, sl.Param, want)
		}
	}
	if k+1 != 2*(maxShareGroups+3) {
		t.Fatalf("%d scalar slots", k+1)
	}
}

func compiledDescriptor(t *testing.T, family, sql string) *rt.QueryDescriptor {
	t.Helper()
	cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql}, stmtDialect{known: true, style: engineStyle[family], family: family})
	if err != nil {
		t.Fatal(err)
	}
	cs.Dollar = engineStyle[family] == rt.DialectDollar
	return blockDescriptor(cs)
}
