package plan

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
)

// Property: a share proof reads back as it was written, without the entries that share nothing.
func TestShareProofRoundTrip(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 4))
	for i := range 300 {
		var entries []ShareEntry
		want := map[string]ShareEntry{}
		for k := range rng.IntN(5) {
			e := ShareEntry{Statement: fmt.Sprintf("S%d", k), Fingerprint: Fingerprint(fmt.Sprint(i, k))}
			for p := range rng.IntN(4) {
				e.Params = append(e.Params, fmt.Sprintf("p%d", p))
			}
			entries = append(entries, e)
			if len(e.Params) > 0 {
				want[e.Statement] = e
			}
		}
		got, err := ParseShareProof(FormatShareProof(entries))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d: %v %v, want %v", i, got, err, want)
		}
	}
	if fp := Fingerprint("SELECT 1"); len(fp) != fingerprintLen || fp == Fingerprint("SELECT 2") {
		t.Fatalf("Fingerprint: %q", fp)
	}
}

// A malformed share proof is refused, naming the line; comments and blank lines are skipped.
func TestParseShareProofErrors(t *testing.T) {
	t.Parallel()
	const fp = "0123456789abcdef"
	if got, err := ParseShareProof([]byte("# c\n\n  S " + fp + " a b  \n")); err != nil || strings.Join(got["S"].Params, ",") != "a,b" {
		t.Fatalf("valid: %v %v", got, err)
	}
	for in, want := range map[string]string{
		"S " + fp:                                    `line 1: want <statement> <fingerprint> <parameter>..., got "S 0123456789abcdef"`,
		"# c\nS 0123456789ABCDEF a":                  `line 2: "0123456789ABCDEF" is not a fingerprint`,
		"S 0123456789abcde a":                        `line 1: "0123456789abcde" is not a fingerprint`,
		"S 0123456789abcdeg a":                       `line 1: "0123456789abcdeg" is not a fingerprint`,
		"S " + fp + " a\nS " + fp + " b":             "line 2: statement S is listed twice",
		"S " + fp + " a b a":                         "line 1: statement S lists parameter a twice",
		"S " + fp + " " + strings.Repeat("a", 1<<17): "token too long",
	} {
		if _, err := ParseShareProof([]byte(in)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%.40q: %v, want %q", in, err, want)
		}
	}
}
