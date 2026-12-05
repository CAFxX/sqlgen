package catalog_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// The constructors admit exactly the filters a statement can answer.
func TestAttributeFilterConstructors(t *testing.T) {
	t.Parallel()
	option := func(key string, values ...string) func() (catalog.AttributeFilter, error) {
		return func() (catalog.AttributeFilter, error) { return catalog.HasOption(key, values...) }
	}
	rng := func(lo, hi *platform.Decimal) func() (catalog.AttributeFilter, error) {
		return func() (catalog.AttributeFilter, error) { return catalog.InRange("size", lo, hi) }
	}
	num := func(s string) *platform.Decimal {
		d, err := platform.ParseDecimal(s)
		if err != nil {
			t.Fatal(err)
		}
		return &d
	}
	ten := strings.Fields("a b c d e f g h i j")
	for name, tc := range map[string]struct {
		build func() (catalog.AttributeFilter, error)
		ok    bool
	}{
		"one option":       {option("os", "ios"), true},
		"ten options":      {option("os", ten...), true},
		"eleven options":   {option("os", append(ten, "k")...), false},
		"no option":        {option("os"), false},
		"empty option":     {option("os", ""), false},
		"long option":      {option("os", strings.Repeat("x", 65)), false},
		"NUL in an option": {option("os", "a\x00"), false},
		"not UTF-8":        {option("os", "\xff"), false},
		"upper-case key":   {option("Os", "a"), false},
		"empty key":        {option("", "a"), false},
		"long key":         {option(strings.Repeat("k", 65), "a"), false},
		"a lower bound":    {rng(num("1"), nil), true},
		"an upper bound":   {rng(nil, num("1")), true},
		"one point":        {rng(num("1"), num("1.0")), true},
		"no bound":         {rng(nil, nil), false},
		"a range of a bad key": {func() (catalog.AttributeFilter, error) {
			return catalog.InRange("Size", num("1"), nil)
		}, false},
		"empty range": {rng(num("2"), num("1")), false},
		"empty by less than a float64 tells": {
			rng(num("10000000000000.0001"), num("10000000000000")), false},
		"a flag": {func() (catalog.AttributeFilter, error) {
			return catalog.HasFlag("five_g", false)
		}, true},
		"a flag of a bad key": {func() (catalog.AttributeFilter, error) {
			return catalog.HasFlag("5g", true)
		}, false},
	} {
		if f, err := tc.build(); (err == nil) != tc.ok || err != nil &&
			!errors.Is(err, catalog.ErrBadFilter) {
			t.Errorf("%s: %+v, %v", name, f, err)
		}
	}
}

// A set of filters holds one per attribute and a bounded number; taking one out leaves the set
// it came from as it was.
func TestAttributeFilterSets(t *testing.T) {
	t.Parallel()
	var all []catalog.AttributeFilter
	for _, key := range strings.Fields("a b c d e f g") {
		f, err := catalog.HasFlag(key, true)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, f)
	}
	for name, bad := range map[string][]catalog.AttributeFilter{
		"too many": all, "twice": {all[0], all[0]}, "not constructed": {{}},
	} {
		if _, err := catalog.AllOf(bad...); !errors.Is(err, catalog.ErrBadFilter) {
			t.Errorf("%s: %v", name, err)
		}
	}
	set, err := catalog.AllOf(all[:3]...)
	if err != nil {
		t.Fatal(err)
	}
	less := set.Without("b")
	if !slices.Equal(less.Keys(), []string{"a", "c"}) ||
		!slices.Equal(set.Keys(), []string{"a", "b", "c"}) {
		t.Errorf("without b: %v, of %v", less.Keys(), set.Keys())
	}
}
