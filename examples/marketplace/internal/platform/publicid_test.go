package platform_test

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Every id has one canonical text form, which parses back (in either case) from every shape the
// application and the drivers hand it around in.
func TestPublicIDRoundTrips(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	for range 1000 {
		var id platform.PublicID
		for i := range id {
			id[i] = byte(r.Uint32())
		}
		s := id.String()
		if len(s) != 36 || strings.ToLower(s) != s || strings.Count(s, "-") != 4 {
			t.Fatalf("not canonical: %q", s)
		}
		for _, text := range []string{s, strings.ToUpper(s)} {
			if got, err := platform.ParsePublicID(text); err != nil || got != id {
				t.Fatalf("ParsePublicID(%q) = %v, %v", text, got, err)
			}
		}
		v, err := id.Value()
		if err != nil || v != s {
			t.Fatalf("Value() = %v, %v", v, err)
		}
		for _, src := range []any{s, []byte(s)} {
			var scanned platform.PublicID
			if err := scanned.Scan(src); err != nil || scanned != id {
				t.Fatalf("Scan(%T) = %v, %v", src, scanned, err)
			}
		}
		b, err := json.Marshal(id)
		var back platform.PublicID
		if err != nil || string(b) != `"`+s+`"` || json.Unmarshal(b, &back) != nil || back != id {
			t.Fatalf("JSON: %s, %v, %v", b, err, back)
		}
	}
}

func TestPublicIDRefusesEverythingElse(t *testing.T) {
	t.Parallel()
	const good = "01900000-0000-7000-8000-00000000000a"
	for _, s := range []string{"", "1", good[1:], good + "0", "{" + good + "}",
		strings.ReplaceAll(good, "-", ""), strings.Replace(good, "a", "g", 1),
		strings.Replace(good, "-", "0", 1), "0190000-00000-7000-8000-00000000000a",
		strings.Replace(good, "00000000000a", "-0000000000a", 1)} {
		if id, err := platform.ParsePublicID(s); !errors.Is(err, platform.ErrBadPublicID) {
			t.Errorf("ParsePublicID(%q) = %v, %v", s, id, err)
		}
		if err := json.Unmarshal([]byte(`"`+s+`"`), new(platform.PublicID)); err == nil {
			t.Errorf("%q unmarshals", s)
		}
	}
	for _, src := range []any{nil, 7, [16]byte{}} {
		if err := new(platform.PublicID).Scan(src); err == nil {
			t.Errorf("Scan(%#v) accepted", src)
		}
	}
}
