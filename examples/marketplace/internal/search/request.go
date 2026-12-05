package search

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search/internal/searchdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
)

// Bounds of a request.
const (
	DefaultPageSize = 24
	MaxPageSize     = 50
	MaxTextLength   = 100 // characters
	MaxBrands       = 5

	maxCursorLength = 2048 // bytes; the longest title (catalog.MaxTitleLength) fits
)

// ErrBadRequest is the error of every request NewRequest refuses.
var ErrBadRequest = errors.New("bad search request")

// Sort is the order of the results.
type Sort string

const (
	Relevance      Sort = "relevance" // best match first; needs a text
	Newest         Sort = "newest"
	PriceLowToHigh Sort = "price_asc" // by the cheapest offer of each product
	PriceHighToLow Sort = "price_desc"
	Title          Sort = "title"
)

// order is the statement's order for the sort; the product's public id breaks every tie.
func (s Sort) order() searchdb.HitsOrder {
	id := searchdb.HitsOrderByProductPublicID
	var terms []searchdb.HitsOrderTerm
	switch s {
	case Relevance:
		terms = []searchdb.HitsOrderTerm{searchdb.HitsOrderByRank.Desc(), id.Desc()}
	case Newest:
		terms = []searchdb.HitsOrderTerm{searchdb.HitsOrderByCreatedAt.Desc(), id.Desc()}
	case PriceLowToHigh:
		terms = []searchdb.HitsOrderTerm{searchdb.HitsOrderByFromPriceMinor.Asc(), id.Asc()}
	case PriceHighToLow:
		terms = []searchdb.HitsOrderTerm{searchdb.HitsOrderByFromPriceMinor.Desc(), id.Desc()}
	case Title:
		terms = []searchdb.HitsOrderTerm{searchdb.HitsOrderByTitle.Asc(), id.Asc()}
	default:
		panic("search: unvalidated sort " + string(s))
	}
	return searchdb.HitsOrderOf(terms...)
}

// Params is a search as the outside world asks for it; NewRequest turns it into a Request. The zero
// value is the first page of everything on offer.
type Params struct {
	Text       string             // web-search syntax over titles and descriptions
	Category   *platform.PublicID // the category and everything below it
	Brands     []string           // brand slugs; any of them
	Attributes []catalog.AttributeFilter
	MinPrice   *int64 // minor units
	MaxPrice   *int64
	Sort       Sort   // empty: Relevance with a Text, Newest without
	Limit      int    // 0: DefaultPageSize
	Cursor     string // Results.Next of the previous page of the same search
}

// Request is a validated search. NewRequest makes them; the zero Request is the one it makes of
// the zero Params.
type Request struct {
	match   catalog.MatchFilter
	price   sellers.PriceRange
	sort    Sort
	limit   int
	countTo int64 // how far matches are counted: MaxCount (tests lower it)
	after   searchdb.HitsSeek
}

// withDefaults fills in what a request leaves open.
func (r Request) withDefaults() Request {
	if r.sort == "" {
		r.sort = Newest
		if r.match.Text != "" {
			r.sort = Relevance
		}
	}
	if r.limit == 0 {
		r.limit = DefaultPageSize
	}
	if r.countTo == 0 {
		r.countTo = MaxCount
	}
	return r
}

// Category is the category searched, nil for the whole marketplace.
func (r Request) Category() *platform.PublicID { return r.match.Category }

// text reports whether s is text the database accepts, of at most maxLength characters.
func text(s string, maxLength int) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0) &&
		utf8.RuneCountInString(s) <= maxLength
}

// NewRequest validates a search.
func NewRequest(p Params) (Request, error) {
	refuse := func(format string, args ...any) (Request, error) {
		return Request{}, fmt.Errorf("%w: "+format, append([]any{ErrBadRequest}, args...)...)
	}
	r := Request{sort: p.Sort, limit: p.Limit}
	r.match.Text = strings.TrimSpace(p.Text)
	if !text(r.match.Text, MaxTextLength) {
		return refuse("the text is at most %d characters", MaxTextLength)
	}
	if p.Category != nil {
		category := *p.Category
		r.match.Category = &category
	}
	if len(p.Brands) > MaxBrands {
		return refuse("at most %d brands", MaxBrands)
	}
	for _, b := range p.Brands {
		if !catalog.IsBrandSlug(b) {
			return refuse("%q is not a brand", b)
		}
	}
	r.match.Brands = slices.Clone(p.Brands)
	var err error
	if r.match.Attributes, err = catalog.AllOf(p.Attributes...); err != nil {
		return refuse("%w", err)
	}
	if r.price, err = sellers.NewPriceRange(p.MinPrice, p.MaxPrice); err != nil {
		return refuse("%w", err)
	}
	switch {
	case r.sort != "" &&
		!slices.Contains([]Sort{Relevance, Newest, PriceLowToHigh, PriceHighToLow, Title}, r.sort):
		return refuse("unknown sort %q", r.sort)
	case r.sort == Relevance && r.match.Text == "":
		return refuse("sorting by relevance needs a text")
	case r.limit < 0 || r.limit > MaxPageSize:
		return refuse("a page has 1 to %d results", MaxPageSize)
	}
	r = r.withDefaults()
	if p.Cursor != "" {
		after, ok := parseCursor(p.Cursor, r.sort)
		if !ok {
			return refuse("the cursor is not one of this search")
		}
		r.after = after
	}
	return r, nil
}

// cursor is what a page token holds: the sort it was made under and the sort key of the last hit of
// the page. It carries public values only; a forged one can do no more than choose where a page
// starts.
type cursor struct {
	Sort    Sort              `json:"s"`
	Rank    float64           `json:"r,omitempty"`
	Price   int64             `json:"p,omitempty"`
	Title   string            `json:"t,omitempty"`
	Created int64             `json:"c,omitempty"` // microseconds since 1970
	Product platform.PublicID `json:"id"`
}

// cursorAfter is the token of the page that follows the hit.
func cursorAfter(h searchdb.Hit, sort Sort) string {
	c := cursor{Sort: sort, Product: h.ProductPublicID}
	switch sort {
	case Relevance:
		c.Rank = h.Rank
	case Newest:
		c.Created = h.CreatedAt.UnixMicro()
	case PriceLowToHigh, PriceHighToLow:
		c.Price = h.FromPriceMinor
	case Title:
		c.Title = h.Title
	}
	b, err := json.Marshal(c)
	if err != nil { // a finite rank and valid text always marshal
		panic("search: " + err.Error())
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// latestCreated bounds the time a cursor may carry to what the database can compare (year 9999).
var latestCreated = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()

// parseCursor reads a token made under sort.
func parseCursor(token string, sort Sort) (searchdb.HitsSeek, bool) {
	if len(token) > maxCursorLength {
		return searchdb.HitsSeek{}, false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil {
		return searchdb.HitsSeek{}, false
	}
	var c cursor
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.InputOffset() != int64(len(b)) || c.Sort != sort ||
		c.Product == (platform.PublicID{}) || !text(c.Title, catalog.MaxTitleLength) ||
		c.Created < 0 || c.Created > latestCreated {
		return searchdb.HitsSeek{}, false
	}
	return searchdb.HitsSeekAt(sort.order(), searchdb.HitsSeekKey{
		Rank: c.Rank, FromPriceMinor: c.Price, Title: c.Title,
		CreatedAt: time.UnixMicro(c.Created).UTC(), ProductPublicID: c.Product,
	}), true
}
