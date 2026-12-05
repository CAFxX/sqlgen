package httpapi

import (
	"context"
	"net/http"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
)

// The bodies of the API. They are written out field by field from the domain types, so that nothing
// the database adds to a row (an internal id above all) reaches a client by accident.

type marketplaceBody struct {
	Slug     string `json:"slug"`
	Name     string `json:"name"`
	Currency string `json:"currency"` // of every price_minor of the response
}

type categoryBody struct {
	ID   platform.PublicID `json:"id"`
	Slug string            `json:"slug"`
	Name string            `json:"name"`
}

type sellerBody struct {
	ID   platform.PublicID `json:"id"`
	Name string            `json:"name"`
}

type searchBody struct {
	Marketplace   marketplaceBody `json:"marketplace"`
	Breadcrumb    []categoryBody  `json:"breadcrumb"`
	Subcategories []categoryBody  `json:"subcategories"`
	Results       []resultBody    `json:"results"`
	Total         int64           `json:"total"`
	MoreThanTotal bool            `json:"more_than_total"`
	Next          string          `json:"next,omitempty"` // the cursor of the following page
	Facets        facetsBody      `json:"facets"`
}

type resultBody struct {
	ID         platform.PublicID `json:"id"`
	Slug       string            `json:"slug"`
	Title      string            `json:"title"`
	Category   string            `json:"category"`
	Brand      *string           `json:"brand"`
	Image      *string           `json:"image"`
	PriceMinor int64             `json:"price_minor"` // the cheapest offer in the price range
	Condition  string            `json:"condition"`   // of that offer
	Seller     sellerBody        `json:"seller"`      // of that offer
	Offers     int64             `json:"offers"`
	Colors     []string          `json:"colors"`
}

type facetsBody struct {
	Categories []categoryCountBody `json:"categories"`
	Brands     []brandCountBody    `json:"brands"`
	Prices     []priceBandBody     `json:"prices"`
	Attributes []attributeBody     `json:"attributes"`
}

type categoryCountBody struct {
	categoryBody
	Products int64 `json:"products"`
}

type brandCountBody struct {
	Slug     string `json:"slug"`
	Name     string `json:"name"`
	Products int64  `json:"products"`
}

type priceBandBody struct {
	MinMinor int64 `json:"min_minor"`
	MaxMinor int64 `json:"max_minor"`
	Products int64 `json:"products"`
}

// attributeBody is the facet of one attribute: its values with their counts, or, for a numeric one,
// the range they span, exactly, as decimals in strings.
type attributeBody struct {
	Key      string            `json:"key"`
	Label    string            `json:"label"`
	Type     string            `json:"type"`
	Unit     *string           `json:"unit,omitempty"`
	Values   []valueBody       `json:"values,omitempty"`
	Min      *platform.Decimal `json:"min,omitempty"`
	Max      *platform.Decimal `json:"max,omitempty"`
	Products int64             `json:"products"`
}

type valueBody struct {
	Value    any     `json:"value"` // an option (a string) or a flag
	Label    *string `json:"label,omitempty"`
	Products int64   `json:"products"`
}

// list maps rows to bodies; no rows are an empty list, not null.
func list[R, B any](rows []R, body func(R) B) []B {
	out := make([]B, len(rows))
	for i, r := range rows {
		out[i] = body(r)
	}
	return out
}

func crumb(c catalog.CategoryCrumb) categoryBody { return categoryBody{c.PublicID, c.Slug, c.Name} }

// attributeFacets groups the facet's rows, which come attribute by attribute.
func attributeFacets(rows []catalog.AttributeFacetRow) []attributeBody {
	out := []attributeBody{}
	for _, r := range rows {
		if len(out) == 0 || out[len(out)-1].Key != r.Key {
			out = append(out, attributeBody{Key: r.Key, Label: r.Label, Type: r.ValueType,
				Unit: r.Unit})
		}
		a := &out[len(out)-1]
		a.Products += r.Products
		switch {
		case r.OptionValue != nil:
			a.Values = append(a.Values, valueBody{*r.OptionValue, r.OptionLabel, r.Products})
		case r.BoolValue != nil:
			a.Values = append(a.Values, valueBody{Value: *r.BoolValue, Products: r.Products})
		default:
			a.Min, a.Max = r.MinValue, r.MaxValue
		}
	}
	return out
}

func searchResponse(p app.SearchPage) searchBody {
	r := p.Results
	return searchBody{
		Marketplace: marketplaceBody{p.Marketplace.Slug, p.Marketplace.Name,
			p.Marketplace.Currency},
		Breadcrumb: list(p.Breadcrumb, crumb),
		Subcategories: list(p.Subcategories, func(c catalog.Category) categoryBody {
			return categoryBody{c.PublicID, c.Slug, c.Name}
		}),
		Results: list(r.Hits, func(h search.Hit) resultBody {
			return resultBody{
				ID: h.ProductPublicID, Slug: h.Slug, Title: h.Title, Category: h.CategoryName,
				Brand: h.BrandName, Image: h.ImageURL, PriceMinor: h.FromPriceMinor,
				Condition: h.Condition, Seller: sellerBody{h.SellerPublicID, h.SellerName},
				Offers: h.Offers, Colors: append([]string{}, h.Colors...),
			}
		}),
		Total: r.Total, MoreThanTotal: r.More, Next: r.Next,
		Facets: facetsBody{
			Categories: list(r.Categories, func(c catalog.CategoryCount) categoryCountBody {
				return categoryCountBody{categoryBody{c.PublicID, c.Slug, c.Name}, c.Products}
			}),
			Brands: list(r.Brands, func(b catalog.BrandCount) brandCountBody {
				return brandCountBody{b.Slug, b.Name, b.Products}
			}),
			Prices:     list(r.Prices, priceBand),
			Attributes: attributeFacets(r.Attributes),
		},
	}
}

func (s *server) search(ctx context.Context, tenant platform.TenantID,
	r *http.Request) (any, error) {
	request, err := parseSearch(r.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	page, err := s.App.Search(ctx, tenant, request)
	if err != nil {
		return nil, err
	}
	return searchResponse(page), nil
}
