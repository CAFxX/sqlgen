package verify

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// The last sort column is unique alone when a unique key is that column; otherwise together with the other
// columns of the smallest key that has it and is made of sort columns only (the first of equals). Names
// compare case-insensitively.
func TestPropertyKeyCovers(t *testing.T) {
	t.Parallel()
	names := []string{"a", "b", "c", "d"}
	const last = "a"
	rng := rand.New(rand.NewPCG(83, 89))
	pick := func() (out []string) { // some of the names, each once, in any order and case
		for _, i := range rng.Perm(len(names))[:rng.IntN(len(names))] {
			if rng.IntN(2) == 0 {
				out = append(out, strings.ToUpper(names[i]))
			} else {
				out = append(out, names[i])
			}
		}
		return out
	}
	outcomes := map[string]int{}
	for range 5000 {
		var keys [][]string
		for range rng.IntN(4) {
			keys = append(keys, pick())
		}
		sort := pick()
		isLast := func(c string) bool { return strings.EqualFold(c, last) }
		sorted := func(c string) bool {
			return isLast(c) || slices.ContainsFunc(sort, func(s string) bool { return strings.EqualFold(s, c) })
		}
		wantAlone := slices.ContainsFunc(keys, func(k []string) bool { return len(k) == 1 && isLast(k[0]) })
		var want []string
		found := false
		for _, k := range keys {
			if wantAlone || !slices.ContainsFunc(k, isLast) || slices.ContainsFunc(k, func(c string) bool { return !sorted(c) }) {
				continue
			}
			rest := slices.DeleteFunc(slices.Clone(k), isLast)
			if !found || len(rest) < len(want) {
				want, found = rest, true
			}
		}
		alone, others := keyCovers(keys, last, sort)
		if alone != wantAlone || !slices.Equal(others, want) {
			t.Fatalf("keyCovers(%q, %q, %q) = %v, %q; want %v, %q", keys, last, sort, alone, others, wantAlone, want)
		}
		switch {
		case wantAlone:
			outcomes["alone"]++
		case len(want) > 0:
			outcomes["together"]++
		default:
			outcomes["not"]++
		}
	}
	if outcomes["alone"] < 300 || outcomes["together"] < 300 || outcomes["not"] < 300 {
		t.Fatalf("outcomes %v: too few of one kind", outcomes)
	}
}

// A float column loses precision exactly in a narrower float.
func TestFloatWidths(t *testing.T) {
	t.Parallel()
	for _, source := range []int{32, 64} {
		for _, goName := range []string{"float32", "float64"} {
			g := parseGoType(goName)
			sev, _ := resultVerdict(famPostgres, sqlType{name: "float", class: clFloat, bits: source, scale: -1}, g)
			if want := source > g.bits; (sev == sevWarning) != want || !want && sev != sevOK {
				t.Errorf("%d-bit float into %s: severity %v", source, goName, sev)
			}
		}
	}
}

// Only sql.Null[T] is looked through: another generic type is the user's own, whatever its argument.
func TestOtherGenericTypesAreNotChecked(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"my.Value[int64]", "pkg.Box[string]", "opt.Option[bool]", "[]sql.Null[int64]"} {
		if g := parseGoType(name); g.known || g.class != clUnknown || g.name != name {
			t.Errorf("parseGoType(%q) = %+v", name, g)
		}
	}
}
