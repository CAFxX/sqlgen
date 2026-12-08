package genrt

import (
	"fmt"
	"slices"
	"testing"
)

// vectors is every vector over values of at most maxLen elements, the empty one included.
func vectors[T any](values []T, maxLen int) [][]T {
	all := [][]T{nil}
	for first, n := 0, 0; n < maxLen; n++ {
		last := len(all)
		for _, v := range all[first:last] {
			for _, x := range values {
				all = append(all, append(slices.Clip(v), x))
			}
		}
		first = last
	}
	return all
}

// A shape tag is exact exactly when every field fits its bits, the collection lengths in particular up to
// 0xFFFF, and no two shapes share an exact tag. Checked over every shape built from values around each limit.
func TestPropertySubqueryShapeIsInjectiveAcrossItsLimits(t *testing.T) {
	t.Parallel()
	lengths := vectors([]int{-1, 0, 1, 2, 0xFFFE, 0xFFFF, 0x10000, 0x10001}, 3)
	seen := map[uint64]string{}
	for _, id := range []uint32{1, 2, 0x3FFF, 0x4000} {
		for _, col := range []uint64{0, 1, 0x7F, 0x80} {
			for _, flag := range []uint64{0, 1, 0xFF, 0x100} {
				for _, lens := range lengths {
					tag := computeSubqueryShape(id, col, flag, 0, false, lens...)
					fits := id <= 0x3FFF && col <= 0x7F && flag <= 0xFF && len(lens) <= 2 &&
						!slices.ContainsFunc(lens, func(n int) bool { return n < 0 || n > 0xFFFF })
					shape := fmt.Sprint(id, col, flag, lens)
					if exact := tag&inexactKeyBit == 0; exact != fits {
						t.Fatalf("shape %s: exact = %v, want %v", shape, exact, fits)
					}
					if !fits {
						continue
					}
					if other, dup := seen[tag]; dup {
						t.Fatalf("shapes %s and %s share the tag %#x", other, shape, tag)
					}
					seen[tag] = shape
				}
			}
		}
	}
}

// The tag of a composable query takes its slice lengths, then its tuple lengths: any number of collections is
// accepted, and only up to two make an exact tag, which tells every pair of lengths apart.
func TestPropertyQueryShapeOverAnyNumberOfCollections(t *testing.T) {
	t.Parallel()
	desc := &QueryDescriptor{StmtID: 5}
	seen := map[uint64]string{}
	for _, lens := range vectors([]int{0, 1, 0xFFFF, 0x10000}, 5) {
		for split := range len(lens) + 1 {
			tag := queryShape(desc, &RenderInput{SliceLens: lens[:split], TupleLens: lens[split:]})
			fits := len(lens) <= 2 && !slices.Contains(lens, 0x10000)
			if exact := tag&inexactKeyBit == 0; exact != fits {
				t.Fatalf("lengths %v split at %d: exact = %v, want %v", lens, split, exact, fits)
			}
			if !fits {
				continue
			}
			// how a descriptor's collections divide into slices and tuples is fixed, so it is no part of the tag
			if other, dup := seen[tag]; dup && other != fmt.Sprint(lens) {
				t.Fatalf("lengths %s and %v share the tag %#x", other, lens, tag)
			}
			seen[tag] = fmt.Sprint(lens)
		}
	}
}

// No two statement variants share an exact key, whatever the number of dimensions and however close a field is
// to the width it is packed into; every variant of ordinary size has an exact key.
func TestPropertyVariantKeyIsInjectiveAcrossItsLimits(t *testing.T) {
	t.Parallel()
	dimensions := vectors([]uint64{0, 1, 0xFFFF, 0x10000, 0xFFFFFFFF, 0x100000000, inexactKeyBit}, 4)
	dimensions = append(dimensions, make([]uint64, 5))
	seen := map[VariantKey]string{}
	for _, id := range []uint32{0, 1, 0x7FFF, 0x8000, 0x10000, 0x10001} {
		for _, col := range []uint64{0, 1, 0x7FFFFF, 0x800000, 0xFFFFFF, 0x1000000} {
			for _, flag := range []uint64{0, 1, 0x3FFFFF, 0x400000} {
				for _, order := range []uint64{0, 1} {
					for _, dims := range dimensions {
						key := MakeVariantKey(id, col, flag, order, dims...)
						ordinary := id >= 1 && id <= 0x7FFF && col <= 0x7FFFFF && flag <= 0x3FFFFF && len(dims) <= 4 &&
							!slices.ContainsFunc(dims, func(d uint64) bool { return d > 0xFFFFFFFF })
						if ordinary && !key.isExact() {
							t.Fatalf("variant %v: no exact key", []any{id, col, flag, order, dims})
						}
						if id == 0 && key.isExact() {
							t.Fatalf("variant %v of an unregistered statement has an exact key", []any{col, flag, order, dims})
						}
						if !key.isExact() {
							continue
						}
						variant := fmt.Sprint(id, col, flag, order, dims)
						if other, dup := seen[key]; dup {
							t.Fatalf("variants %s and %s share the key %v", other, variant, key)
						}
						seen[key] = variant
					}
				}
			}
		}
	}
}
