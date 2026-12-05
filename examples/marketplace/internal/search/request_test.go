package search

import (
	"encoding/base64"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search/internal/searchdb"
)

var everySort = []Sort{Relevance, Newest, PriceLowToHigh, PriceHighToLow, Title}

// The cursor made after any hit fits its bound, is accepted by the same sort and puts the page
// after exactly that hit's sort key; no other sort accepts it.
func TestCursorRoundTrips(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(3, 4))
	alphabet := []rune("aZ0 \"\\<>&\t\n\x01é€𝄞")
	for range 500 {
		title := make([]rune, r.IntN(catalog.MaxTitleLength+1))
		for i := range title {
			title[i] = alphabet[r.IntN(len(alphabet))]
		}
		hit := searchdb.Hit{
			Rank: math.Float64frombits(r.Uint64() >> 2), FromPriceMinor: r.Int64(),
			Title:           string(title),
			CreatedAt:       time.UnixMicro(r.Int64N(catalog.LatestCreated.UnixMicro() + 1)),
			ProductPublicID: platform.PublicID{byte(r.Uint32()), 1},
		}
		sort := everySort[r.IntN(len(everySort))]
		token := cursorAfter(hit, sort)
		got, ok := parseCursor(token, sort)
		key := searchdb.HitsSeekKey{CreatedAt: time.UnixMicro(0).UTC(),
			ProductPublicID: hit.ProductPublicID}
		switch sort {
		case Relevance:
			key.Rank = hit.Rank
		case Newest:
			key.CreatedAt = hit.CreatedAt.UTC()
		case PriceLowToHigh, PriceHighToLow:
			key.FromPriceMinor = hit.FromPriceMinor
		case Title:
			key.Title = hit.Title
		}
		want := searchdb.HitsSeekAt(sort.order(), key)
		if !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s cursor of %+v (%d bytes): accepted %v", sort, hit, len(token), ok)
		}
		for _, other := range everySort {
			if _, ok := parseCursor(token, other); ok && other != sort {
				t.Fatalf("a %s cursor was accepted by %s", sort, other)
			}
		}
	}
}

func TestForgedCursorsAreRefused(t *testing.T) {
	t.Parallel()
	const id = `"id":"01900000-0000-7000-8000-00000000000a"`
	encode := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	if _, ok := parseCursor(encode(`{"s":"newest",`+id+`}`), Newest); !ok {
		t.Fatal("the baseline of the forgeries is refused")
	}
	long := strings.Repeat("x", catalog.MaxTitleLength+1)
	// spaced is a well-formed cursor of n bytes before encoding
	spaced := func(n int) string {
		body := `{"s":"newest",` + id
		return encode(body + strings.Repeat(" ", n-len(body)-1) + "}")
	}
	if token := spaced(maxCursorLength / 4 * 3); len(token) != maxCursorLength {
		t.Fatalf("a token of %d bytes", len(token))
	} else if _, ok := parseCursor(token, Newest); !ok {
		t.Fatal("a cursor of the largest length is refused")
	}
	for name, token := range map[string]string{
		"not base64":      "!!!",
		"padded":          base64.URLEncoding.EncodeToString([]byte(`{"s":"newest",` + id + `} `)),
		"not JSON":        encode("newest"),
		"truncated":       encode(`{"s":"newest",` + id),
		"trailing data":   encode(`{"s":"newest",` + id + `}{}`),
		"unknown field":   encode(`{"s":"newest","x":1,` + id + `}`),
		"no product":      encode(`{"s":"newest"}`),
		"a bad product":   encode(`{"s":"newest","id":"7"}`),
		"another sort":    encode(`{"s":"title",` + id + `}`),
		"NUL in a title":  encode(`{"s":"newest","t":"\u0000",` + id + `}`),
		"a long title":    encode(`{"s":"newest","t":"` + long + `",` + id + `}`),
		"before the era":  encode(`{"s":"newest","c":-1,` + id + `}`),
		"after the era":   encode(`{"s":"newest","c":9223372036854775807,` + id + `}`),
		"a huge rank":     encode(`{"s":"newest","r":1e999,` + id + `}`),
		"a price as text": encode(`{"s":"newest","p":"1",` + id + `}`),
		"too long":        spaced(maxCursorLength/4*3 + 1),
	} {
		if _, ok := parseCursor(token, Newest); ok {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestNewRequest(t *testing.T) {
	t.Parallel()
	flag, err := catalog.HasFlag("wireless", true)
	if err != nil {
		t.Fatal(err)
	}
	negative := int64(-1)
	for name, bad := range map[string]Params{
		"long text":       {Text: strings.Repeat("é", MaxTextLength+1)},
		"NUL in the text": {Text: "a\x00"},
		"not UTF-8":       {Text: "\xff"},
		"too many brands": {Brands: strings.Fields("a b c d e f")},
		"a bad brand":     {Brands: []string{"A"}},
		"a long brand":    {Brands: []string{strings.Repeat("a", 65)}},
		"a filter twice":  {Attributes: []catalog.AttributeFilter{flag, flag}},
		"a bad price":     {MinPrice: &negative},
		"unknown sort":    {Sort: "random"},
		"relevance alone": {Sort: Relevance},
		"blank relevance": {Sort: Relevance, Text: "  "},
		"negative limit":  {Limit: -1},
		"large limit":     {Limit: MaxPageSize + 1},
		"a bad cursor":    {Cursor: "x"},
	} {
		if r, err := NewRequest(bad); !errors.Is(err, ErrBadRequest) {
			t.Errorf("%s: %+v, %v", name, r, err)
		}
	}
	for _, tc := range []struct {
		p     Params
		sort  Sort
		limit int
		text  string
	}{
		{Params{}, Newest, DefaultPageSize, ""},
		{Params{Brands: []string{strings.Repeat("a", 64)}}, Newest, DefaultPageSize, ""},
		{Params{Text: " ultra "}, Relevance, DefaultPageSize, "ultra"},
		{Params{Text: strings.Repeat("é", MaxTextLength), Sort: Title, Limit: MaxPageSize}, Title,
			MaxPageSize, strings.Repeat("é", MaxTextLength)},
	} {
		r, err := NewRequest(tc.p)
		if err != nil || r.sort != tc.sort || r.limit != tc.limit || r.match.Text != tc.text ||
			r.countTo != MaxCount {
			t.Errorf("%+v: %+v, %v", tc.p, r, err)
		}
	}
	// what the caller keeps hold of cannot change a request afterwards
	category, brands := platform.PublicID{1}, []string{"a"}
	r, err := NewRequest(Params{Category: &category, Brands: brands})
	if err != nil {
		t.Fatal(err)
	}
	category[0], brands[0] = 2, "b"
	if *r.Category() != (platform.PublicID{1}) || r.match.Brands[0] != "a" {
		t.Errorf("the request changed with its input: %+v", r.match)
	}
}

// Counting stops one past the bound, which only says that there are more.
func TestCountIsCapped(t *testing.T) {
	t.Parallel()
	for count, want := range map[int64]struct {
		total int64
		more  bool
	}{0: {0, false}, MaxCount: {MaxCount, false}, MaxCount + 1: {MaxCount, true}} {
		if total, more := capped(count, MaxCount); total != want.total || more != want.more {
			t.Errorf("capped(%d) = %d, %v", count, total, more)
		}
	}
}
