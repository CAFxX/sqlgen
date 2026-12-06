package verify

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/plan"
)

const shareStatements = `  - name: S
    kind: many
    sql: |
      SELECT t.a:int64 FROM t WHERE {?F: t.z = :t:int64 AND} t.x = :t AND t.y = :u:int64 AND t.w = :u
  - name: Changed
    kind: many
    sql: SELECT t.a:int64 FROM t WHERE t.x = :x:int64 AND t.y = :x
`

const shareSQL = "SELECT t.a:int64 FROM t WHERE {?F: t.z = :t:int64 AND} t.x = :t AND t.y = :u:int64 AND t.w = :u\n"

// sharePlan writes a configuration with shareStatements, whose share proof shares S's :t, has an entry made
// from other SQL for Changed and one for a statement it lacks; it returns the configuration's plan.
func sharePlan(t *testing.T, withProof bool) *plan.Plan {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "sqlgen.yaml")
	cfg := "package: p\ndialect: postgres\n"
	if withProof {
		cfg += "share_proof: sqlgen.shares\n"
		proof := plan.FormatShareProof([]plan.ShareEntry{
			{Statement: "S", Fingerprint: plan.Fingerprint(shareSQL), Params: []string{"t"}},
			{Statement: "Changed", Fingerprint: "0123456789abcdef", Params: []string{"x"}},
			{Statement: "Gone", Fingerprint: "0123456789abcdef", Params: []string{"x"}},
		})
		if err := os.WriteFile(filepath.Join(dir, "sqlgen.shares"), proof, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg += "statements:\n" + shareStatements
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := plan.FromYAML(path, []byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

var placeholderRe = regexp.MustCompile(`\$([0-9]+)`)

// typedEngine describes a statement with every placeholder typed int8 (OID 20) except where oid says
// otherwise (oid receives the placeholder number and how many the SQL has; 0 keeps int8).
func typedEngine(oid func(n, of int) uint32) *fakeEngine {
	return &fakeEngine{fam: famPostgres, fn: func(sql string) (*description, error) {
		d := &description{paramsKnown: true}
		seen := map[string]bool{}
		for _, m := range placeholderRe.FindAllStringSubmatch(sql, -1) {
			seen[m[1]] = true
		}
		for n := 1; n <= len(seen); n++ {
			id, name := uint32(20), "int8"
			if o := oid(n, len(seen)); o != 0 {
				id, name = o, "int4"
			}
			d.params = append(d.params, sqlType{name: name, class: clInt, bits: 64, scale: -1})
			d.paramIDs = append(d.paramIDs, id)
		}
		return d, nil
	}}
}

func alike(int, int) uint32 { return 0 }

// A configuration with a share proof: the proven parameter S's :t passes; S's :u, typed alike but not
// listed, Changed (proven for other SQL) and the statement the proof lists but the configuration lacks are
// warnings, which writing the proof (prove) resolves: it lists every proven parameter for the current SQL.
func TestShareFindingsAndProof(t *testing.T) {
	t.Parallel()
	p := sharePlan(t, true)
	findings, sum, err := check(context.Background(), typedEngine(alike), p, "f.yaml", false)
	if err != nil {
		t.Fatal(err)
	}
	got := messages(findings)
	for _, want := range []string{
		"f.yaml:5: warning: S: the database types every mention of :u alike, but the share proof does not list it",
		"f.yaml:9: warning: Changed: the share proof was made from other SQL",
		"f.yaml: warning: Gone: the share proof lists a statement the configuration does not have",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if sum.Errors != 0 || sum.Warnings != 3 {
		t.Errorf("summary %+v:\n%s", sum, got)
	}

	findings, _, err = check(context.Background(), typedEngine(alike), p, "f.yaml", true)
	if err != nil || len(findings) != 0 {
		t.Fatalf("prove: %v\n%s", err, messages(findings))
	}
	written, err := os.ReadFile(p.ShareProof)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := plan.ParseShareProof(written)
	if err != nil {
		t.Fatal(err)
	}
	changed := p.Statements[1].Fingerprint
	if s, c := entries["S"], entries["Changed"]; len(entries) != 2 || s.Fingerprint != plan.Fingerprint(shareSQL) ||
		strings.Join(s.Params, " ") != "t u" || c.Fingerprint != changed || strings.Join(c.Params, " ") != "x" {
		t.Fatalf("written proof:\n%s", written)
	}

	// without a share proof, a parameter that could share is no finding
	findings, _, err = check(context.Background(), typedEngine(alike), sharePlan(t, false), "f.yaml", false)
	if err != nil || len(findings) != 0 {
		t.Fatalf("no share proof: %v\n%s", err, messages(findings))
	}
}

// A shared parameter that the check cannot prove is an error: the database types its mentions apart, the
// statement with one placeholder per mention does not prepare or its parameters are not typed, or a variant
// of the statement does not prepare. A broken connection aborts the check.
func TestShareDisproofs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := sharePlan(t, true)
	shared := "f.yaml:5: error: S: parameter :t is sent once for all its mentions, but "
	for _, tc := range []struct {
		name string
		eng  *fakeEngine
		want string
	}{
		{"typed apart", typedEngine(func(n, of int) uint32 {
			if of == 4 && n == 2 {
				return 23
			}
			return 0
		}), shared + "the database types its mentions in S [blocks F] differently: $1 int8 (oid 20), $2 int4 (oid 23)"},
		{"unshared does not prepare", &fakeEngine{fam: famPostgres, fn: func(sql string) (*description, error) {
			if strings.Contains(sql, "$4") {
				return nil, &errSQL{errors.New("could not determine data type of parameter $1")}
			}
			return typedEngine(alike).fn(sql)
		}}, shared + "S [blocks F] with one placeholder per mention does not prepare: could not determine data type of parameter $1"},
		{"untyped", &fakeEngine{fam: famPostgres, fn: func(string) (*description, error) { return &description{}, nil }},
			shared + "the database does not type the parameters of S"},
		{"nothing prepares", &fakeEngine{fam: famPostgres, fn: func(string) (*description, error) {
			return nil, &errSQL{errors.New("relation t does not exist")}
		}}, shared + "its variant base does not prepare"},
	} {
		findings, _, err := check(ctx, tc.eng, p, "f.yaml", false)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := messages(findings); !strings.Contains(got, tc.want) {
			t.Errorf("%s: missing %q in\n%s", tc.name, tc.want, got)
		}
	}

	broken := &fakeEngine{fam: famPostgres, fn: func(sql string) (*description, error) {
		if strings.Contains(sql, "$4") {
			return nil, errors.New("connection reset")
		}
		return typedEngine(alike).fn(sql)
	}}
	if _, _, err := check(ctx, broken, p, "f.yaml", false); err == nil || !strings.Contains(err.Error(), "f.yaml: statement S: connection reset") {
		t.Errorf("broken connection: %v", err)
	}
	short := &fakeEngine{fam: famPostgres, fn: func(sql string) (*description, error) {
		return &description{paramsKnown: true, params: []sqlType{{name: "int8"}}, paramIDs: []uint32{20}}, nil
	}}
	if _, _, err := check(ctx, short, p, "f.yaml", false); err == nil || !strings.Contains(err.Error(), "internal error: mention $2 of :u beyond the 1 parameters described") {
		t.Errorf("short description: %v", err)
	}
	unwritable := sharePlan(t, true)
	unwritable.ShareProof = filepath.Join(unwritable.ShareProof, "x", "y")
	if _, _, err := check(ctx, typedEngine(alike), unwritable, "f.yaml", true); err == nil {
		t.Error("an unwritable share proof wrote")
	}
}

// Prove needs a configuration that names a share proof; it fails before it connects.
func TestProveNeedsShareProof(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "sqlgen.yaml")
	if err := os.WriteFile(path, []byte("package: p\ndialect: postgres\nstatements:\n"+shareStatements), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Prove(context.Background(), path, "postgres://nowhere.invalid/x"); err == nil || !strings.Contains(err.Error(), "names no share proof file") {
		t.Fatalf("Prove: %v", err)
	}
}
