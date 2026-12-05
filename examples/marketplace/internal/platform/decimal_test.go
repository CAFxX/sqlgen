package platform_test

import (
	"encoding/json"
	"errors"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// randomDecimal writes a number in any of the ways ParseDecimal admits, zeros to spare included;
// few distinct digits, so that equal numbers come up.
func randomDecimal(r *rand.Rand) string {
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = "0019"[r.IntN(4)]
		}
		return string(b)
	}
	s := digits(1 + r.IntN(19)>>r.IntN(5))
	if r.IntN(2) == 0 {
		s += "." + digits(1+r.IntN(20)>>r.IntN(5))
	}
	if r.IntN(2) == 0 {
		s = "-" + s
	}
	return s
}

// A parsed number is the number written, in its one canonical form, which every way in and out
// preserves; numbers compare, and are equal, as they do exactly.
func TestDecimalIsExact(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(5, 6))
	exact := func(s string) *big.Rat {
		q, ok := new(big.Rat).SetString(s)
		if !ok {
			t.Fatalf("not a number: %q", s)
		}
		return q
	}
	parse := func(s string) platform.Decimal {
		d, err := platform.ParseDecimal(s)
		if err != nil {
			t.Fatalf("ParseDecimal(%q): %v", s, err)
		}
		return d
	}
	for range 3000 {
		a, b := randomDecimal(r), randomDecimal(r)
		x, y := parse(a), parse(b)
		s := x.String()
		whole, fraction, point := strings.Cut(strings.TrimPrefix(s, "-"), ".")
		if exact(s).Cmp(exact(a)) != 0 || s == "-0" ||
			len(whole) > 1 && whole[0] == '0' || point && strings.HasSuffix("0"+fraction, "0") {
			t.Fatalf("ParseDecimal(%q) = %q", a, s)
		}
		if want := exact(a).Cmp(exact(b)); x.Cmp(y) != want || (x == y) != (want == 0) {
			t.Fatalf("%q against %q: Cmp %d, equal %v, want %d", a, b, x.Cmp(y), x == y, want)
		}
		v, err := x.Value()
		if err != nil || v != s {
			t.Fatalf("Value() = %v, %v", v, err)
		}
		for _, src := range []any{a, []byte(a)} {
			var scanned platform.Decimal
			if err := scanned.Scan(src); err != nil || scanned != x {
				t.Fatalf("Scan(%T %q) = %v, %v", src, a, scanned, err)
			}
		}
		if j, err := json.Marshal(x); err != nil || string(j) != `"`+s+`"` {
			t.Fatalf("JSON: %s, %v", j, err)
		}
	}
}

func TestDecimalRefusesEverythingElse(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"", "-", ".", "1.", ".5", "+1", "--1", "1.2.3", "1e3", "0x1",
		"1_000", "1/2", " 1", "1 ", "NaN", "Inf", "-Infinity", "١", "1,5",
		strings.Repeat("1", 20), "1." + strings.Repeat("1", 21)} {
		if d, err := platform.ParseDecimal(s); !errors.Is(err, platform.ErrBadDecimal) {
			t.Errorf("ParseDecimal(%q) = %v, %v", s, d, err)
		}
	}
	for _, src := range []any{nil, 7, 1.5, "x"} {
		if err := new(platform.Decimal).Scan(src); err == nil {
			t.Errorf("Scan(%#v) accepted", src)
		}
	}
}
