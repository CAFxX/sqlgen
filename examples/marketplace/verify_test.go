package marketplace_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/verify"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// sqlgen-verify against the migrated database, connecting as the application role: every statement
// of every module prepares in every variant its generated code can send, with the declared result
// types, nullability and keyset requirements. A finding fails the test unless it is listed in
// justified, with the reason.
func TestVerifyEveryModuleConfig(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	configs, err := filepath.Glob("internal/*/sqlgen.yaml")
	if err != nil || len(configs) == 0 {
		t.Fatalf("no configurations: %v", err)
	}
	for _, path := range configs {
		t.Run(filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			findings, summary, err := verify.Check(context.Background(), path,
				d.DSN(platform.RoleApp))
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%+v", summary)
			for _, f := range findings {
				if why := justification(f); why != "" {
					t.Logf("accepted: %s: %s\n\t(%s)", f.Statement, f.Message, why)
					continue
				}
				t.Errorf("%s:%d: %v: %s [%s]: %s", f.File, f.Line, f.Severity, f.Statement,
					f.Variant, f.Message)
			}
		})
	}
}

// justification returns why a finding is not a defect of the example, or "" when it is one.
func justification(f verify.Finding) string {
	switch {
	case strings.Contains(f.Message, "is not unique: no primary key or unique index") &&
		strings.Contains(f.Message, "(products.id)"):
		return "sqlgen-verify wants a unique index on the last sort column alone, but every " +
			"tenant-owned key is (tenant_id, id) and the " +
			"statement filters tenant_id = $1, which makes id unique within the result; " +
			"DOGFOOD.md, finding 4"
	case strings.Contains(f.Message, "does not prepare with any query of this configuration in "+
		"its sqlgen.Query slots"):
		return "the statement composes other modules' public queries (tenants.PartyDirectory, " +
			"catalog.SellableVariants, ...), which are not in this configuration; the sellers, " +
			"search and app tests run it against the database; DOGFOOD.md, finding 5"
	case f.Statement == "Hits" || f.Statement == "SoldProducts" || f.Statement == "CountProducts":
		if strings.HasPrefix(f.Message, "not verified: no other statement of this configuration") {
			return "search owns no table: every relation of its statements is another module's " +
				"query, so none can be prepared from this configuration alone; the oracle tests " +
				"of the search package run every variant against the database; DOGFOOD.md, " +
				"finding 5"
		}
	}
	return ""
}
