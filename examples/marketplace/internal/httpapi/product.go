package httpapi

import (
	"context"
	"net/http"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
)

type productBody struct {
	Marketplace marketplaceBody   `json:"marketplace"`
	ID          platform.PublicID `json:"id"`
	Slug        string            `json:"slug"`
	Title       string            `json:"title"`
	Description string            `json:"description"`
	Brand       *string           `json:"brand"`
	Breadcrumb  []categoryBody    `json:"breadcrumb"`
	Images      []imageBody       `json:"images"`
	Variants    []variantBody     `json:"variants"`
	Attributes  []specBody        `json:"attributes"`
	Related     []relatedBody     `json:"related"`
	Components  []componentBody   `json:"components"`
	// the bundle is too deeply or widely nested for its components to be listed
	ComponentsOmitted bool        `json:"components_omitted"`
	Offers            []offerBody `json:"offers"` // cheapest first
}

type imageBody struct {
	URL     string `json:"url"`
	Alt     string `json:"alt"`
	Primary bool   `json:"primary"`
}

type variantBody struct {
	ID      platform.PublicID `json:"id"`
	SKU     string            `json:"sku"`
	Color   *string           `json:"color"`
	Size    *string           `json:"size"`
	GTIN    *string           `json:"gtin"`
	WeightG *int32            `json:"weight_g"`
}

type specBody struct {
	Key   string  `json:"key"`
	Label string  `json:"label"`
	Unit  *string `json:"unit,omitempty"`
	Value any     `json:"value"`                 // a string, a number or a boolean
	Name  *string `json:"value_label,omitempty"` // of an option
}

type relatedBody struct {
	Relation  string            `json:"relation"`
	Direction string            `json:"direction"` // "out": this product is the subject
	ID        platform.PublicID `json:"id"`
	Slug      string            `json:"slug"`
	Title     string            `json:"title"`
}

// componentBody is one content of a bundle. One on sale is named and linked, one that was keeps
// its title only, and of one that never was only the quantity shows (see catalog.BundleContents).
type componentBody struct {
	ID       *platform.PublicID `json:"id,omitempty"`
	Slug     *string            `json:"slug,omitempty"`
	Title    *string            `json:"title,omitempty"`
	Quantity int64              `json:"quantity"`
}

func component(c catalog.BundleComponent) componentBody {
	return componentBody{c.ProductPublicID, c.Slug, c.Title, c.Quantity}
}

type offerBody struct {
	ID         platform.PublicID `json:"id"`
	VariantID  platform.PublicID `json:"variant_id"`
	SKU        string            `json:"sku"`
	Condition  string            `json:"condition"`
	PriceMinor int64             `json:"price_minor"`
	Seller     sellerBody        `json:"seller"`
}

// specValue is the one typed value of an attribute.
func specValue(a catalog.ProductAttribute) any {
	switch {
	case a.OptionValue != nil:
		return *a.OptionValue
	case a.TextValue != nil:
		return *a.TextValue
	case a.IntValue != nil:
		return *a.IntValue
	case a.DecValue != nil:
		return *a.DecValue
	case a.BoolValue != nil:
		return *a.BoolValue
	}
	return nil // the table's constraint rules this out
}

func priceBand(b sellers.PriceBand) priceBandBody {
	return priceBandBody{b.MinMinor, b.MaxMinor, b.Products}
}

func productResponse(p app.ProductPage) productBody {
	d := p.Product
	return productBody{
		Marketplace: marketplaceBody{p.Marketplace.Slug, p.Marketplace.Name,
			p.Marketplace.Currency},
		ID: d.PublicID, Slug: d.Slug, Title: d.Title, Description: d.Description,
		Brand: d.BrandName, Breadcrumb: list(p.Breadcrumb, crumb),
		Images: list(p.Images, func(i catalog.Image) imageBody {
			return imageBody{i.URL, i.Alt, i.IsPrimary}
		}),
		Variants: list(p.Variants, func(v catalog.Variant) variantBody {
			return variantBody{v.PublicID, v.SKU, v.Color, v.Size, v.Gtin, v.WeightG}
		}),
		Attributes: list(p.Attributes, func(a catalog.ProductAttribute) specBody {
			return specBody{a.Key, a.Label, a.Unit, specValue(a), a.OptionLabel}
		}),
		Related: list(p.Related, func(r catalog.Related) relatedBody {
			return relatedBody{r.Relation, r.Direction, r.RelatedPublicID, r.Slug, r.Title}
		}),
		Components:        list(p.Contents.Components, component),
		ComponentsOmitted: p.Contents.OverBounds,
		Offers: list(p.Offers, func(o sellers.ProductOffer) offerBody {
			return offerBody{o.ListingPublicID, o.VariantPublicID, o.SKU, o.Condition,
				o.PriceMinor, sellerBody{o.SellerPublicID, o.SellerName}}
		}),
	}
}

func (s *server) product(ctx context.Context, tenant platform.TenantID,
	r *http.Request) (any, error) {
	id, err := platform.ParsePublicID(r.PathValue("id"))
	if err != nil {
		return nil, badInput("%v", err)
	}
	if r.URL.RawQuery != "" {
		return nil, badInput("a product page takes no parameters")
	}
	page, err := s.App.ProductPage(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	if page.Contents.OverBounds { // the page is served; the data wants an operator
		s.Log.WarnContext(ctx, "bundle contents omitted: past the bounds of their expansion",
			"path", r.URL.Path)
	}
	return productResponse(page), nil
}
