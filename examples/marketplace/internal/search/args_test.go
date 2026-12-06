package search_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

var placeholder = regexp.MustCompile(`\$[0-9]+`)

// A facet mentions the marketplace (and the category it opens) several times; the catalog's share
// proof (internal/catalog/sqlgen.shares, written by sqlgen-verify) proves every mention typed
// alike, so each is sent once, every mention reading the same $N: CategoryFacet's own seven
// arguments are two (the tenant five times, the parent twice), AttributeFacet's three tenants one,
// BrandFacet's two one. The scope each counts shares one $N of its own besides: the matches
// compose CategorySubtree, whose tenant is proven too (ProductMatches itself shares nothing:
// verify cannot fill its two sqlgen.Query slots, so it proves none of its parameters).
func TestFacetsSendEachParameterOnce(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	db, recorded := d.PlatformRecording(t, platform.RoleApp)
	heavy := demanding(t, d, tn.Categories["electronics"])
	run(t, db, tn.ID, heavy) // warms the statement cache
	recorded.Take()
	run(t, db, tn.ID, heavy)
	facets := map[string]string{ // the start of each facet's statement
		"CategoryFacet":  "WITH RECURSIVE below AS",
		"AttributeFacet": "WITH counted AS MATERIALIZED",
		"BrandFacet":     "WITH n AS MATERIALIZED",
	}
	saved := map[string][]int{}
	var args, bytes int
	for _, s := range recorded.Take() {
		sent := 0
		for _, a := range s.Args {
			// pgx's stdlib passes its options as arguments
			if !strings.HasPrefix(fmt.Sprintf("%T", a), "pgx.") {
				sent++
			}
		}
		args, bytes = args+sent, bytes+len(s.SQL)
		for name, start := range facets {
			if strings.HasPrefix(s.SQL, start) {
				// every mention is a placeholder: those beyond the arguments sent read a shared $N
				saved[name] = append(saved[name], len(placeholder.FindAllString(s.SQL, -1))-sent)
			}
		}
	}
	t.Logf("a demanding search sends %d arguments and %d bytes of SQL", args, bytes)
	const scope = 1
	want := map[string]int{
		"CategoryFacet": 5 + scope, "AttributeFacet": 2 + scope, "BrandFacet": 1 + scope,
	}
	for name, n := range want {
		if len(saved[name]) == 0 {
			t.Errorf("%s did not run", name)
		}
		for _, got := range saved[name] {
			if got != n {
				t.Errorf("%s sent %d arguments fewer than it has mentions, want %d", name, got, n)
			}
		}
	}
}
