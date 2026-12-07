package seed

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
)

// made is one generated product before it has a slug: its title, attributes and the variant axes.
type made struct {
	title string
	// Key and one typed field; the slug is filled in later
	vals          []catalog.AttributeValueInput
	colors, sizes []string
}

func text(k, v string) catalog.AttributeValueInput {
	return catalog.AttributeValueInput{Key: k, Text: str(v)}
}
func num(k string, v int64) catalog.AttributeValueInput {
	return catalog.AttributeValueInput{Key: k, Int: i64(v)}
}

// dec is a decimal value written as its shortest decimal form, so that 15.6 is 15.6 exactly.
func dec(k string, v float64) catalog.AttributeValueInput {
	d, err := platform.ParseDecimal(strconv.FormatFloat(v, 'f', -1, 64))
	if err != nil {
		panic(err) // a finite float64 always has a plain decimal form
	}
	return catalog.AttributeValueInput{Key: k, Decimal: &d}
}
func flag(k string, v bool) catalog.AttributeValueInput {
	return catalog.AttributeValueInput{Key: k, Bool: boolean(v)}
}
func opt(k, v string) catalog.AttributeValueInput {
	return catalog.AttributeValueInput{Key: k, Option: str(v)}
}

type leaf struct {
	category string
	group    string // brands[group]
	lines    []string
	base     int64 // a typical price, minor units
	gen      func(r *rand.Rand, brand, line string) made
}

var (
	apparelColors = []string{"white", "black", "navy"}
	apparelSizes  = []string{"S", "M", "L", "XL"}
	shoeSizes     = []string{"38", "40", "42", "44"}
	deviceColors  = []string{"silver", "graphite", "blue"}
	formats       = []string{"paperback", "hardcover"}
)

var leaves = []leaf{
	{"laptops", "tech", []string{"Aero", "Slate", "Forge", "Ultra"}, 99900,
		func(r *rand.Rand, b, l string) made {
			scr, mem := pick(r, []float64{13.3, 14, 15.6, 16}), pick(r, []int64{8, 16, 32, 64})
			return made{title: fmt.Sprintf("%s %s %.1f\" %dGB", b, l, scr, mem),
				colors: deviceColors[:2], vals: []catalog.AttributeValueInput{
					dec("screen_in", scr), opt("processor", pick(r, options("processor"))),
					num("memory_gb", mem),
					num("storage_gb", pick(r, []int64{256, 512, 1024, 2048})),
					flag("touchscreen", r.IntN(4) == 0)}}
		}},
	{"monitors", "tech", []string{"Vista", "Panel", "Clarity"}, 32900,
		func(r *rand.Rand, b, l string) made {
			scr, hz := pick(r, []float64{24, 27, 32, 34}), pick(r, []int64{60, 75, 144, 165})
			return made{title: fmt.Sprintf("%s %s %.0f\" %dHz Monitor", b, l, scr, hz),
				colors: []string{"black"},
				vals:   []catalog.AttributeValueInput{dec("screen_in", scr), num("refresh_hz", hz)}}
		}},
	{"keyboards", "tech", []string{"Click", "Type", "Strike"}, 8900,
		func(r *rand.Rand, b, l string) made {
			layout := pick(r, options("layout"))
			return made{title: fmt.Sprintf("%s %s Keyboard (%s)", b, l, strings.ToUpper(layout)),
				colors: []string{"black", "white"},
				vals: []catalog.AttributeValueInput{
					opt("layout", layout), flag("wireless", r.IntN(2) == 0)}}
		}},
	{"smartphones", "tech", []string{"Nova", "Pulse", "Edge"}, 69900,
		func(r *rand.Rand, b, l string) made {
			gb := pick(r, []int64{64, 128, 256, 512})
			return made{title: fmt.Sprintf("%s %s %dGB", b, l, gb), colors: []string{
				"black", "blue", "green"}, vals: []catalog.AttributeValueInput{
				opt("os", pick(r, []string{"ios", "android"})), num("storage_gb", gb),
				flag("five_g", r.IntN(5) != 0)}}
		}},
	{"tablets", "tech", []string{"Tab", "Canvas", "Slate Pad"}, 44900,
		func(r *rand.Rand, b, l string) made {
			gb := pick(r, []int64{64, 128, 256})
			return made{title: fmt.Sprintf("%s %s Tablet %dGB", b, l, gb), colors: deviceColors[:2],
				vals: []catalog.AttributeValueInput{opt("os", pick(r, []string{"ios", "android"})),
					num("storage_gb", gb)}}
		}},
	{"headphones", "tech", []string{"Wave", "Studio", "Beat"}, 15900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Headphones", b, l), colors: []string{
				"black", "white"},
				vals: []catalog.AttributeValueInput{flag("wireless", r.IntN(4) != 0),
					flag("noise_cancelling", r.IntN(2) == 0)}}
		}},
	{"speakers", "tech", []string{"Boom", "Room", "Mini"}, 12900,
		func(r *rand.Rand, b, l string) made {
			w := pick(r, []int64{10, 20, 40, 80})
			return made{title: fmt.Sprintf("%s %s %dW Speaker", b, l, w), colors: []string{
				"black", "red"},
				vals: []catalog.AttributeValueInput{flag("wireless", true), num("power_w", w)}}
		}},
	{"mens-tshirts", "fashion", []string{"Everyday", "Crew", "Pocket"}, 2900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s T-shirt", b, l), colors: apparelColors,
				sizes: apparelSizes[:3], vals: []catalog.AttributeValueInput{
					opt("fabric", pick(r, []string{"cotton", "linen", "polyester"})),
					opt("fit", pick(r, options("fit")))}}
		}},
	{"mens-jackets", "fashion", []string{"Harbor", "Field", "Trail"}, 14900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Jacket", b, l), colors: []string{"navy", "black"},
				sizes: apparelSizes, vals: []catalog.AttributeValueInput{
					opt("fabric", pick(r, []string{"wool", "polyester", "denim", "leather"})),
					opt("fit", pick(r, options("fit"))), flag("waterproof", r.IntN(2) == 0)}}
		}},
	{"womens-dresses", "fashion", []string{"Summer", "Evening", "Wrap"}, 7900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Dress", b, l), colors: []string{
				"black", "navy", "white"}, sizes: apparelSizes[:3],
				vals: []catalog.AttributeValueInput{
					opt("fabric", pick(r, []string{"cotton", "linen", "polyester"})),
					opt("silhouette", pick(r, options("silhouette")))}}
		}},
	{"womens-jackets", "fashion", []string{"City", "Peak", "Drift"}, 13900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Jacket", b, l), colors: []string{"black", "navy"},
				sizes: apparelSizes[:3], vals: []catalog.AttributeValueInput{
					opt("fabric", pick(r, []string{"wool", "polyester", "denim"})),
					flag("waterproof", r.IntN(2) == 0)}}
		}},
	{"sneakers", "fashion", []string{"Runner", "Court", "Street"}, 8900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Sneakers", b, l), colors: []string{
				"white", "black"},
				sizes: shoeSizes,
				vals: []catalog.AttributeValueInput{
					opt("fabric", pick(r, []string{"canvas", "leather", "polyester"}))}}
		}},
	{"boots", "fashion", []string{"Ridge", "Timber", "Moor"}, 15900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Boots", b, l), colors: []string{"brown", "black"},
				sizes: shoeSizes,
				vals:  []catalog.AttributeValueInput{opt("fabric", "leather")}}
		}},
	{"chairs", "home", []string{"Nook", "Lounge", "Desk"}, 12900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Chair", b, l), colors: []string{"oak", "black"},
				vals: []catalog.AttributeValueInput{
					opt("material", pick(r, []string{"oak", "walnut", "steel", "plastic"})),
					num("width_cm", pick(r, []int64{45, 50, 55, 60})),
					num("height_cm", pick(r, []int64{80, 90, 100})),
					flag("ergonomic", r.IntN(3) == 0)}}
		}},
	{"tables", "home", []string{"Plank", "Round", "Fold"}, 24900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Table", b, l),
				vals: []catalog.AttributeValueInput{
					opt("material", pick(r, []string{"oak", "walnut", "glass", "steel"})),
					num("width_cm", pick(r, []int64{80, 120, 160, 200})), num("height_cm", 74)}}
		}},
	{"shelves", "home", []string{"Stack", "Ladder", "Cube"}, 9900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Shelf", b, l),
				vals: []catalog.AttributeValueInput{
					opt("material", pick(r, []string{"oak", "steel", "plastic"})), num("width_cm",
						pick(r, []int64{60, 80, 100})),
					num("height_cm", pick(r, []int64{120, 180, 200}))}}
		}},
	{"cookware", "home", []string{"Sear", "Simmer", "Roast"}, 6900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Pan", b, l), vals: []catalog.AttributeValueInput{
				opt("material", pick(r, []string{"steel", "cast-iron", "ceramic"})),
				flag("dishwasher_safe", r.IntN(2) == 0)}}
		}},
	{"appliances", "home", []string{"Whirl", "Brew", "Toast"}, 8900,
		func(r *rand.Rand, b, l string) made {
			return made{title: fmt.Sprintf("%s %s Kettle", b, l), colors: []string{
				"steel", "black"},
				vals: []catalog.AttributeValueInput{
					opt("material", pick(r, []string{"steel", "plastic", "glass"})),
					num("appliance_watts",
						pick(r, []int64{1500, 2000, 2400}))}}
		}},
	{"fiction", "books", []string{"The Quiet Harbor", "Salt and Iron", "A Map of Rain", "Lanterns"},
		1400, bookGen("fiction")},
	{"nonfiction", "books", []string{"Making Software Last", "The Slow Web", "Small Databases",
		"Notes on Queues"}, 2400, bookGen("nonfiction")},
}

func bookGen(kind string) func(r *rand.Rand, brand, line string) made {
	authors := []string{"A. Marlowe", "R. Ito", "S. Delacroix", "K. Mbeki", "L. Sandberg",
		"P. Hartmann"}
	return func(r *rand.Rand, publisher, title string) made {
		return made{title: fmt.Sprintf("%s (%s)", title, publisher), sizes: formats,
			vals: []catalog.AttributeValueInput{
				text("author", pick(r, authors)), num("pages", int64(120+r.IntN(500))),
				opt("language", pick(r, []string{"en", "en", "it", "de", "fr"}))}}
	}
}

func buildCatalog(r *rand.Rand, tenant string, perLeaf int) *catalogData {
	d := &catalogData{drafts: map[string]bool{}, bySlug: map[string][]string{},
		basePrice: map[string]int64{}}
	for _, group := range []string{"tech", "fashion", "home", "books"} {
		for _, b := range brands[group] {
			d.brands = append(d.brands, catalog.BrandInput{Slug: slugify(b), Name: b})
		}
	}

	depth := map[string]int{}
	for _, c := range categories {
		lvl := 0
		if c.parent != "" {
			lvl = depth[c.parent] + 1
		}
		depth[c.slug] = lvl
		for len(d.categoryLevels) <= lvl {
			d.categoryLevels = append(d.categoryLevels, nil)
		}
		var parent *string
		if c.parent != "" {
			parent = str(c.parent)
		}
		d.categoryLevels[lvl] = append(d.categoryLevels[lvl], catalog.CategoryInput{Slug: c.slug,
			Name: c.name, ParentSlug: parent, Position: int32(len(d.categoryLevels[lvl]))})
	}
	for i, a := range attributes {
		var unit *string
		if a.unit != "" {
			unit = str(a.unit)
		}
		d.definitions = append(d.definitions, catalog.AttributeDefinitionInput{
			CategorySlug: a.category, Key: a.key, Label: a.label, ValueType: a.typ, Unit: unit,
			Required: a.required, Filterable: a.typ != catalog.TypeText, Position: int32(i)})
		for j, o := range a.options {
			d.options = append(d.options, catalog.AttributeOptionInput{AttributeKey: a.key,
				Value: o, Label: strings.ToUpper(o[:1]) + o[1:], Position: int32(j)})
		}
	}

	serial := 0
	add := func(category, brand string, m made, base int64, withVariants bool) string {
		serial++
		slug := fmt.Sprintf("%s-%03d", slugify(m.title), serial)
		d.products = append(d.products, catalog.ProductInput{
			Slug: slug, Title: m.title, Description: fmt.Sprintf("%s by %s, from the %s range.",
				m.title, brand, category),
			BrandSlug: str(slugify(brand)), CategorySlug: category})
		d.bySlug[category] = append(d.bySlug[category], slug)
		d.basePrice[slug] = base
		for _, v := range m.vals {
			v.ProductSlug = slug
			d.values = append(d.values, v)
		}
		for n := 0; n < 1+r.IntN(3); n++ {
			d.images = append(d.images, catalog.ImageInput{ProductSlug: slug, URL: fmt.Sprintf(
				"https://img.example.test/%s/%s-%d.jpg", tenant, slug, n+1),
				Alt: m.title, Position: int32(n), Primary: n == 0})
		}
		if withVariants {
			d.addVariants(r, slug, m)
		}
		return slug
	}

	for _, lf := range leaves {
		for n := 0; n < perLeaf; n++ {
			brand := pick(r, brands[lf.group])
			add(lf.category, brand, lf.gen(r, brand, pick(r, lf.lines)), lf.base, true)
		}
	}
	// Two drafts that cannot go live.
	d.drafts[addDraft(d, draftMissingAttribute, "laptops", "Nordlux Aero Prototype", true)] = true
	d.drafts[addDraft(d, draftNoVariant, "nonfiction", "Unfinished Manuscript", false)] = true

	// Bundles, one nested in another.
	pickOf := func(category string, n int) string { s := d.bySlug[category]; return s[n%len(s)] }
	starter := add("bundles", "Nordlux", made{title: "Home Office Starter Bundle"}, 119900, true)
	pro := add("bundles", "Nordlux", made{title: "Home Office Pro Bundle"}, 199900, true)
	duo := add("bundles", "Helix", made{title: "Audio Duo Bundle"}, 34900, true)
	part := func(from, to string, q int32) catalog.RelationInput {
		return catalog.RelationInput{FromSlug: from, ToSlug: to, Relation: catalog.PartOfBundle,
			Quantity: &q}
	}
	d.relations = append(d.relations,
		part(pickOf("laptops", 0), starter, 1), part(pickOf("monitors", 0), starter, 1),
		part(pickOf("keyboards", 0), starter, 1),
		part(starter, pro, 1), part(pickOf("monitors", 1), pro, 2),
		part(pickOf("headphones", 0), duo, 1), part(pickOf("speakers", 0), duo, 2))

	// The graph around laptops.
	rel := func(from, to, kind string) {
		d.relations = append(d.relations, catalog.RelationInput{FromSlug: from, ToSlug: to,
			Relation: kind})
	}
	laptops := d.bySlug["laptops"]
	for i, l := range laptops {
		rel(pickOf("keyboards", i), l, catalog.AccessoryTo)
		rel(l, pickOf("monitors", i), catalog.CompatibleWith)
		if i > 0 {
			rel(l, laptops[i-1], catalog.ReplacementFor)
		}
		if i+2 < len(laptops) {
			rel(laptops[i+2], l, catalog.SubstituteFor)
		}
	}
	for i, s := range d.bySlug["smartphones"] {
		rel(pickOf("headphones", i), s, catalog.AccessoryTo)
	}
	return d
}

func addDraft(d *catalogData, slug, category, title string, variant bool) string {
	d.products = append(d.products, catalog.ProductInput{Slug: slug, Title: title,
		Description: "Not ready to sell.", BrandSlug: str("nordlux"), CategorySlug: category})
	d.bySlug[category] = append(d.bySlug[category], slug)
	if variant {
		d.variants = append(d.variants, catalog.VariantInput{
			ProductSlug: slug, SKU: strings.ToUpper(slug)})
	}
	// laptop draft: no processor, no memory
	vals := []catalog.AttributeValueInput{dec("screen_in", 14)}
	if category == "nonfiction" {
		// book draft: nothing to sell yet
		vals = []catalog.AttributeValueInput{text("author", "Anon"), num("pages", 10)}
	}
	for _, v := range vals {
		v.ProductSlug = slug
		d.values = append(d.values, v)
	}
	return slug
}

func options(key string) []string {
	for _, a := range attributes {
		if a.key == key {
			return a.options
		}
	}
	panic("seed: no attribute " + key)
}

// addVariants creates the colour x size grid of a product (at most four variants).
func (d *catalogData) addVariants(r *rand.Rand, slug string, m made) {
	colors, sizes := m.colors, m.sizes
	if len(colors) == 0 {
		colors = []string{""}
	}
	if len(sizes) == 0 {
		sizes = []string{""}
	}
	n := 0
	for _, c := range colors {
		for _, s := range sizes {
			if n == 4 {
				return
			}
			n++
			v := catalog.VariantInput{ProductSlug: slug, SKU: strings.ToUpper(slug)}
			if c != "" {
				v.Color, v.SKU = str(c), v.SKU+"-"+skuPart(c)
			}
			if s != "" {
				v.Size, v.SKU = str(s), v.SKU+"-"+skuPart(s)
			}
			if r.IntN(3) == 0 {
				w := int32(100 + r.IntN(2000))
				v.WeightG = &w
			}
			d.variants = append(d.variants, v)
		}
	}
}

// listingsFor picks the variants one seller offers: distinct, with a price near the product's
// typical one.
func listingsFor(r *rand.Rand, d *catalogData, n, seller int) []sellers.ListingInput {
	var live []catalog.VariantInput
	for _, v := range d.variants {
		if !d.drafts[v.ProductSlug] {
			live = append(live, v)
		}
	}
	r.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })
	n = min(n, len(live))
	out := make([]sellers.ListingInput, n)
	for i, v := range live[:n] {
		price := d.basePrice[v.ProductSlug] * int64(80+r.IntN(50)) / 100
		price = price/100*100 - 1
		cond := sellers.ConditionNew
		switch r.IntN(10) {
		case 0:
			cond = sellers.ConditionUsed
		case 1:
			cond = sellers.ConditionRefurbished
		case 2:
			cond = sellers.ConditionLikeNew
		}
		out[i] = sellers.ListingInput{VariantSKU: v.SKU, SellerSKU: fmt.Sprintf("S%02d-%s", seller+
			1, v.SKU), Condition: cond, PriceMinor: max(price, 99)}
	}
	return out
}
