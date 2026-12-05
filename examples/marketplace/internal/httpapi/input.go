package httpapi

import (
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
)

// maxQueryLength bounds the query string of a search; every legitimate one is far shorter.
const maxQueryLength = 8 << 10

func badInput(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{errBadInput}, args...)...)
}

// parseSearch turns a query string into a validated search. Unknown parameters, and repeated ones
// that take one value, are refused: a request means exactly one thing or nothing.
func parseSearch(rawQuery string) (search.Request, error) {
	refuse := func(err error) (search.Request, error) { return search.Request{}, err }
	if len(rawQuery) > maxQueryLength {
		return refuse(badInput("the query is longer than %d bytes", maxQueryLength))
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return refuse(badInput("%v", err))
	}
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names) // attribute filters are applied, and their facets listed, in a fixed order
	var p search.Params
	for _, name := range names {
		all := values[name]
		value := all[0]
		prefix, key, _ := strings.Cut(name, ".")
		if len(all) > 1 && name != "brand" && prefix != "opt" {
			return refuse(badInput("%s is given %d times", name, len(all)))
		}
		var err error
		switch {
		case name == "q":
			p.Text = value
		case name == "category":
			var id platform.PublicID
			id, err = platform.ParsePublicID(value)
			p.Category = &id
		case name == "brand":
			p.Brands = all
		case name == "min_price":
			p.MinPrice, err = parsePrice(value)
		case name == "max_price":
			p.MaxPrice, err = parsePrice(value)
		case name == "sort":
			p.Sort = search.Sort(value)
			if value == "" {
				err = fmt.Errorf("empty")
			}
		case name == "limit":
			p.Limit, err = strconv.Atoi(value)
			if err == nil && p.Limit == 0 {
				err = fmt.Errorf("a page has at least one result")
			}
		case name == "cursor":
			p.Cursor = value
		case key != "" && (prefix == "opt" || prefix == "flag" || prefix == "range"):
			var f catalog.AttributeFilter
			f, err = parseFilter(prefix, key, all)
			p.Attributes = append(p.Attributes, f)
		default:
			return refuse(badInput("unknown parameter %q", name))
		}
		if err != nil {
			return refuse(badInput("%s: %v", name, err))
		}
	}
	return search.NewRequest(p)
}

func parsePrice(s string) (*int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	return &v, err
}

// parseFilter reads one attribute filter: opt.<key>=v (repeatable), flag.<key>=true|false or
// range.<key>=lo..hi with either bound left out.
func parseFilter(kind, key string, values []string) (catalog.AttributeFilter, error) {
	var none catalog.AttributeFilter
	switch kind {
	case "opt":
		return catalog.HasOption(key, values...)
	case "flag":
		if v := values[0]; v == "true" || v == "false" {
			return catalog.HasFlag(key, v == "true")
		}
		return none, fmt.Errorf("want true or false")
	}
	lo, hi, found := strings.Cut(values[0], "..")
	if !found {
		return none, fmt.Errorf("want lo..hi")
	}
	var bounds [2]*platform.Decimal
	for i, s := range []string{lo, hi} {
		if s == "" {
			continue
		}
		v, err := platform.ParseDecimal(s)
		if err != nil {
			return none, err
		}
		bounds[i] = &v
	}
	return catalog.InRange(key, bounds[0], bounds[1])
}
