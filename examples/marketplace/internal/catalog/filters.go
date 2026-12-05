package catalog

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog/internal/catalogdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

// Bounds of the attribute filters of one search; they bound its statement and its facets.
const (
	MaxAttributeFilters = 6
	MaxFilterOptions    = 10
)

// Bounds of what the catalog stores and a client sends back, as a filter or inside a page cursor.
// The database's constraints hold the same ones (migrations/002_read_side.sql), so that nothing a
// page or a facet shows is refused when asked about; a test pins the two together.
const (
	MaxTitleLength = 200 // characters
	maxOptionValue = 64  // bytes, of an option's value and of free text
)

// LatestCreated is the latest time a product may have been created at; the earliest is 1970.
var LatestCreated = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

// ErrBadFilter is the error of every attribute filter the constructors refuse.
var ErrBadFilter = errors.New("bad attribute filter")

var (
	attributeKey = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	brandSlug    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
)

// IsBrandSlug reports whether s can name a brand.
func IsBrandSlug(s string) bool { return brandSlug.MatchString(s) }

// AttributeFilter requires something of one attribute of a product. HasOption, HasFlag and InRange
// make the only valid ones.
type AttributeFilter struct {
	key     string
	options []string
	flag    *bool
	lo, hi  *platform.Decimal
}

func filterError(key, format string, args ...any) error {
	return fmt.Errorf("%w on %q: %s", ErrBadFilter, key, fmt.Sprintf(format, args...))
}

func newFilter(key string) (AttributeFilter, error) {
	if !attributeKey.MatchString(key) {
		return AttributeFilter{}, filterError(key, "not an attribute key")
	}
	return AttributeFilter{key: key}, nil
}

// HasOption requires the enum (or text) attribute to be one of the values.
func HasOption(key string, oneOf ...string) (AttributeFilter, error) {
	f, err := newFilter(key)
	if err != nil {
		return f, err
	}
	if len(oneOf) == 0 || len(oneOf) > MaxFilterOptions {
		return f, filterError(key, "want 1 to %d values, got %d", MaxFilterOptions, len(oneOf))
	}
	for _, v := range oneOf {
		if v == "" || len(v) > maxOptionValue || !utf8.ValidString(v) ||
			strings.ContainsRune(v, 0) {
			return f, filterError(key, "a value is 1 to %d bytes of text", maxOptionValue)
		}
	}
	f.options = slices.Clone(oneOf)
	return f, nil
}

// HasFlag requires the boolean attribute to be want.
func HasFlag(key string, want bool) (AttributeFilter, error) {
	f, err := newFilter(key)
	f.flag = &want
	return f, err
}

// InRange requires the numeric attribute to be within [lo, hi]; either bound may be nil, not both.
func InRange(key string, lo, hi *platform.Decimal) (AttributeFilter, error) {
	f, err := newFilter(key)
	if err != nil {
		return f, err
	}
	if lo == nil && hi == nil {
		return f, filterError(key, "a range needs a bound")
	}
	if lo != nil && hi != nil && lo.Cmp(*hi) > 0 {
		return f, filterError(key, "the range is empty")
	}
	copyOf := func(p *platform.Decimal) *platform.Decimal {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	f.lo, f.hi = copyOf(lo), copyOf(hi)
	return f, nil
}

// AttributeFilters is a set of filters, at most one per attribute; a product must satisfy all of
// them. The zero value requires nothing.
type AttributeFilters struct{ list []AttributeFilter }

// AllOf collects filters; AllOf() requires nothing.
func AllOf(filters ...AttributeFilter) (AttributeFilters, error) {
	if len(filters) > MaxAttributeFilters {
		return AttributeFilters{}, fmt.Errorf("%w: at most %d attributes, got %d", ErrBadFilter,
			MaxAttributeFilters, len(filters))
	}
	for i, f := range filters {
		if f.key == "" {
			return AttributeFilters{}, fmt.Errorf("%w: not made by a constructor", ErrBadFilter)
		}
		sameKey := func(g AttributeFilter) bool { return g.key == f.key }
		if slices.ContainsFunc(filters[:i], sameKey) {
			return AttributeFilters{}, filterError(f.key, "given twice")
		}
	}
	return AttributeFilters{slices.Clone(filters)}, nil
}

// Keys lists the filtered attributes, in the order they were given.
func (s AttributeFilters) Keys() []string {
	keys := make([]string, len(s.list))
	for i, f := range s.list {
		keys[i] = f.key
	}
	return keys
}

// Without is the set less the filter on key: the scope of that attribute's own facet.
func (s AttributeFilters) Without(key string) AttributeFilters {
	return AttributeFilters{slices.DeleteFunc(slices.Clone(s.list),
		func(f AttributeFilter) bool { return f.key == key })}
}

// query is the query of the products that satisfy the filters; the set must not be empty.
func (s AttributeFilters) query(tenant platform.TenantID) runtime.Query {
	var rows []catalogdb.AttributeFilterRow
	for _, f := range s.list {
		if len(f.options) == 0 {
			rows = append(rows, catalogdb.AttributeFilterRow{
				Key: f.key, Min: f.lo, Max: f.hi, Flag: f.flag})
		}
		for _, v := range f.options {
			rows = append(rows, catalogdb.AttributeFilterRow{Key: f.key, Value: &v})
		}
	}
	return catalogdb.ProductsWithAttributesQuery(rows, int64(tenant))
}
