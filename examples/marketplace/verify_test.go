package marketplace_test

import (
	"context"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/verify"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// writeShareProof makes TestVerifyEveryModuleConfig rewrite each module's share proof
// (sqlgen-verify -write-share-proof) before scripts/sqlgen-all.sh regenerates the code:
// go test -run TestVerifyEveryModuleConfig . -args -write-share-proof.
var writeShareProof = flag.Bool("write-share-proof", false,
	"rewrite every module's share proof")

// sqlgen-verify against the migrated database, connecting as the application role: every statement
// of every module prepares in every variant its generated code can send, with the declared result
// types, nullability and keyset requirements. A finding fails the test unless composed explains it,
// and every explanation has to be needed.
func TestVerifyEveryModuleConfig(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	configs, err := filepath.Glob("internal/*/sqlgen.yaml")
	if err != nil || len(configs) == 0 {
		t.Fatalf("no configurations: %v", err)
	}
	for _, path := range configs {
		module := filepath.Base(filepath.Dir(path))
		t.Run(module, func(t *testing.T) {
			check := verify.Check
			if *writeShareProof {
				check = verify.Prove
			}
			findings, summary, err := check(context.Background(), path, d.DSN(platform.RoleApp))
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%+v", summary)
			accepted := map[string]bool{}
			for _, f := range findings {
				if why := composed[module][f.Statement]; why != "" && unfilledSlot(f) {
					t.Logf("accepted: %s: %s\n\t(%s)", f.Statement, f.Message, why)
					accepted[f.Statement] = true
					continue
				}
				t.Errorf("%s:%d: %v: %s [%s]: %s", f.File, f.Line, f.Severity, f.Statement,
					f.Variant, f.Message)
			}
			for statement := range composed[module] {
				if !accepted[statement] {
					t.Errorf("composed lists %s, of which verify does not complain", statement)
				}
			}
		})
	}
}

// composed lists, by module, the statements whose sqlgen.Query slots sqlgen-verify cannot fill,
// with why; the named tests run them against the database instead (DOGFOOD.md, finding 5).
var composed = map[string]map[string]string{
	"catalog": {
		"ProductMatches": "InCategories and WithAttributes together are two slots (search tests)",
	},
	"search": {
		"Hits":          "search owns no table, four slots (search tests)",
		"SoldProducts":  "search owns no table, three slots (search tests)",
		"CountProducts": "search owns no table (search tests)",
	},
	"sellers": {
		"GetSeller":      "composes tenants.PartyDirectory (sellers tests)",
		"ListSellers":    "composes tenants.PartyDirectory (sellers tests)",
		"ImportListings": "composes catalog.SellableVariants (sellers, app tests)",
		"ProductOffers":  "composes catalog and tenants queries into three slots (app tests)",
		"PriceFacet":     "composes catalog queries into two of its slots (search tests)",
	},
}

func unfilledSlot(f verify.Finding) bool {
	return f.Severity == verify.Warning && (strings.HasPrefix(f.Message, "does not prepare with "+
		"any query of this configuration in its sqlgen.Query slots") ||
		strings.HasPrefix(f.Message, "not verified: no other statement of this configuration "+
			"has a query"))
}
