package sqlgen

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// A byte continues a PostgreSQL identifier when it is an ASCII letter or digit, '_', '$' or part of a
// multi-byte character, so a "$q$" right after it belongs to the word; after any other byte it opens a
// dollar-quoted string. Checked for every byte.
func TestEveryByteBeforeADollarQuote(t *testing.T) {
	t.Parallel()
	lx := lexerFor("postgres")
	for b := range 256 {
		identifier := b == '_' || b == '$' || b >= 0x80 ||
			b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
		s := "x" + string([]byte{byte(b)}) + "$q$ body $q$"
		end, kind, err := lx.token(s, 2)
		if err != nil {
			t.Errorf("byte %#x: %v", b, err)
			continue
		}
		if identifier && kind != tokNone || !identifier && (kind != tokString || end != len(s)) {
			t.Errorf("byte %#x: token of kind %d to %d, want a dollar-quoted string: %v", b, kind, end, !identifier)
		}
	}
}

// The close of an optional block is its first '}' outside strings, quoted names and comments; a "{?" before it
// outside them is a nested block, which is refused. A brace or a question mark alone is ordinary SQL.
func TestPropertyConditionalBlockClose(t *testing.T) {
	t.Parallel()
	lx := lexerFor("postgres")
	// each fragment, and what of it is SQL text: quoted text and comments are opaque
	fragments := [][2]string{
		{"a", "a"}, {" ", " "}, {"{", "{"}, {"?", "?"}, {"}", "}"},
		{"'{?}'", "x"}, {`"}"`, "x"}, {"/* {? } */", "x"}, {"-- }{?\n", "x"},
	}
	rng := rand.New(rand.NewPCG(47, 53))
	outcomes := map[string]int{}
	for range 5000 {
		var sql, masked strings.Builder
		for range rng.IntN(8) {
			f := fragments[rng.IntN(len(fragments))]
			sql.WriteString(f[0])
			// the mask keeps offsets: an opaque fragment is as long as its text
			masked.WriteString(f[1])
			masked.WriteString(strings.Repeat("x", len(f[0])-len(f[1])))
		}
		s, text := sql.String(), masked.String()
		closing := strings.IndexByte(text, '}')
		before := text
		if closing >= 0 {
			before = text[:closing]
		}
		got, err := findConditionalBlockClose(lx, s, 0)
		switch {
		case strings.Contains(before, "{?"):
			outcomes["nested"]++
			if err == nil || !strings.Contains(err.Error(), "nested") {
				t.Fatalf("%q: close = %d, err = %v; want a nested block", s, got, err)
			}
		case closing < 0:
			outcomes["unclosed"]++
			if err == nil || !strings.Contains(err.Error(), "unclosed") {
				t.Fatalf("%q: close = %d, err = %v; want unclosed", s, got, err)
			}
		default:
			outcomes["closed"]++
			if err != nil || got != closing {
				t.Fatalf("%q: close = %d, err = %v; want %d", s, got, err, closing)
			}
		}
	}
	if outcomes["nested"] < 100 || outcomes["unclosed"] < 100 || outcomes["closed"] < 100 {
		t.Fatalf("outcomes %v: too few of one kind", outcomes)
	}
}

// A statement refers to an output column by position exactly when an item of its ORDER BY is a bare integer,
// signed or parenthesized included; integers inside other expressions, quoted text and comments are not
// positions.
func TestPropertyReferencesByPosition(t *testing.T) {
	t.Parallel()
	positions := []string{"1", "2 DESC", "+3", "-1", "(4)", "((5))", "12 ASC NULLS LAST", "/* a */ 6", "7 /* b */"}
	others := []string{"id", "f(2)", "a + 1", "1.5", "'8'", `"9"`, "x2", "(a)", "lower(name) DESC", "a /* 1 */",
		// not SQL a server takes: a quoted item still is no integer, and none starts right after it
		"'a' 2"}
	lx := lexerFor("sqlite")
	rng := rand.New(rand.NewPCG(59, 61))
	for range 3000 {
		var items []string
		want := false
		for range 1 + rng.IntN(4) {
			if rng.IntN(4) == 0 {
				items = append(items, positions[rng.IntN(len(positions))])
				want = true
			} else {
				items = append(items, others[rng.IntN(len(others))])
			}
		}
		s := "SELECT a, b FROM t WHERE c = 3 ORDER BY " + strings.Join(items, ", ") + " LIMIT 10"
		if got := refersByPosition(lx, s); got != want {
			t.Fatalf("refersByPosition(%q) = %v, want %v", s, got, want)
		}
	}
}

// A plain name is identifiers, bare or quoted, separated by dots, and nothing else.
func TestPropertyPlainName(t *testing.T) {
	t.Parallel()
	identifiers := []string{"a", "Name", "_x1", `"order"`, `"a.b"`}
	others := []string{"1", "'s'", "+", "(", ",", "."}
	rng := rand.New(rand.NewPCG(67, 71))
	lx := lexerFor("postgres")
	plain := 0
	for range 5000 {
		var parts []string
		want := true
		n := 1 + rng.IntN(5)
		for i := range n {
			part, fits := ".", i%2 == 1
			if i%2 == 0 {
				part, fits = identifiers[rng.IntN(len(identifiers))], true
			}
			if rng.IntN(5) == 0 { // something else in this place
				if all := append(others[:len(others):len(others)], identifiers...); i%2 == 0 {
					part = others[rng.IntN(len(others))]
					fits = false
				} else {
					part = all[rng.IntN(len(all))]
					fits = part == "."
				}
			}
			parts = append(parts, part)
			want = want && fits
		}
		want = want && n%2 == 1
		s := strings.Join(parts, " ")
		if got := isPlainName(lx, s); got != want {
			t.Fatalf("isPlainName(%q) = %v, want %v", s, got, want)
		}
		if want {
			plain++
		}
	}
	if plain < 500 {
		t.Fatalf("only %d plain names", plain)
	}
}

// On SQLite a '$' that continues an identifier belongs to it; elsewhere, before a byte that can be in a name,
// it starts a native parameter, which a statement must not have.
func TestSQLiteDollarInNamesAndParameters(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		column string
		native bool
	}{
		{"a$b", false}, {"a1$b", false}, {"a_$b", false}, {"a$$b", false}, {"\u00e9$b", false}, {"\u00c0$b", false}, {"1 AS a$\u00e9", false},
		{"$b", true}, {"1,$b", true}, {"($b)", true}, {"1+$b", true}, {"$\u00e9", true}, {"$$b", true}, {"@\u00e9", true},
	} {
		_, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: "SELECT " + tc.column + " AS v:int64 FROM t"},
			stmtDialect{known: true, style: rt.DialectQuestion, family: "sqlite"})
		if (err != nil) != tc.native {
			t.Errorf("%q: err = %v, want a native parameter: %v", tc.column, err, tc.native)
		}
	}
}
