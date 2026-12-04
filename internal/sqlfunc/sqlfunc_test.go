package sqlfunc

import (
	"slices"
	"testing"
)

// A name cannot be both an aggregate and known not to be one. (That the aggregate sets are complete is
// checked against the engines' catalogs by verify's TestCheckUserAggregates.)
func TestSetsAreDisjointAndLowerCase(t *testing.T) {
	t.Parallel()
	for _, d := range []string{"", "postgres", "cockroachdb", "mysql", "mariadb", "sqlite"} {
		aggs, scalars := Aggregates(d), Scalars(d)
		if !slices.IsSorted(aggs) || !slices.IsSorted(scalars) || !IsAggregate(d, "count") || !IsScalar(d, "coalesce") {
			t.Fatalf("%s: %v %v", d, aggs, scalars)
		}
		for _, f := range scalars {
			if IsAggregate(d, f) || !IsScalar(d, f) {
				t.Errorf("%s: %s is in both sets", d, f)
			}
		}
		for _, f := range slices.Concat(aggs, scalars) {
			for _, c := range f {
				if c >= 'A' && c <= 'Z' {
					t.Errorf("%s: %s is not in lower case", d, f)
				}
			}
		}
	}
}
