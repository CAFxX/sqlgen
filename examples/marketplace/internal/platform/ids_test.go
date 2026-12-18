package platform_test

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// A set of ids travels as the text of a bigint[], as PostgreSQL writes it, and parses back to
// itself; what is not such a text is refused.
func TestIDArraysRoundTrip(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(3, 4))
	for range 1000 {
		ids := make([]int64, r.IntN(5))
		for i := range ids {
			ids[i] = r.Int64() - r.Int64()
		}
		text := platform.IDArray(ids)
		got, err := platform.ParseIDArray(text)
		if err != nil || !slices.Equal(got, ids) || got == nil {
			t.Fatalf("%v as %q parses as %v, %v", ids, text, got, err)
		}
	}
	for text, want := range map[string][]int64{"{}": {}, "{7}": {7}, "{1,-2}": {1, -2},
		"{9223372036854775807}": {1<<63 - 1}} {
		if got, err := platform.ParseIDArray(text); err != nil || !slices.Equal(got, want) {
			t.Errorf("%q parses as %v, %v", text, got, err)
		}
	}
	for _, text := range []string{"", "{", "}", "1,2", "{1,}", "{,1}", "{NULL}", "{{1}}", "{1 }",
		"{9223372036854775808}", "{1}x"} {
		if got, err := platform.ParseIDArray(text); err == nil {
			t.Errorf("%q parses as %v", text, got)
		}
	}
}
