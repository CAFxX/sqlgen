package seed

import "github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"

// The taxonomy every seeded marketplace starts from: categories parents-first, the attributes that
// hang off them (an attribute applies to its category and everything below) and the brands.

type cat struct{ slug, name, parent string }

var categories = []cat{
	{"electronics", "Electronics", ""},
	{"fashion", "Fashion", ""},
	{"home", "Home & Garden", ""},
	{"books", "Books", ""},

	{"computers", "Computers", "electronics"},
	{"phones", "Phones & Tablets", "electronics"},
	{"audio", "Audio", "electronics"},
	{"bundles", "Bundles", "electronics"},
	{"laptops", "Laptops", "computers"},
	{"monitors", "Monitors", "computers"},
	{"keyboards", "Keyboards", "electronics"},
	{"smartphones", "Smartphones", "phones"},
	{"tablets", "Tablets", "phones"},
	{"headphones", "Headphones", "audio"},
	{"speakers", "Speakers", "audio"},

	{"mens", "Men's Clothing", "fashion"},
	{"womens", "Women's Clothing", "fashion"},
	{"footwear", "Footwear", "fashion"},
	{"mens-tshirts", "T-shirts", "mens"},
	{"mens-jackets", "Jackets", "mens"},
	{"womens-dresses", "Dresses", "womens"},
	{"womens-jackets", "Jackets", "womens"},
	{"sneakers", "Sneakers", "footwear"},
	{"boots", "Boots", "footwear"},

	{"furniture", "Furniture", "home"},
	{"kitchen", "Kitchen", "home"},
	{"chairs", "Chairs", "furniture"},
	{"tables", "Tables", "furniture"},
	{"shelves", "Shelving", "furniture"},
	{"cookware", "Cookware", "kitchen"},
	{"appliances", "Appliances", "kitchen"},

	{"fiction", "Fiction", "books"},
	{"nonfiction", "Non-fiction", "books"},
}

type attr struct {
	category, key, label, typ, unit string
	required                        bool
	options                         []string
}

var attributes = []attr{
	{"electronics", "storage_gb", "Storage", catalog.TypeInteger, "GB", false, nil},
	{"electronics", "wireless", "Wireless", catalog.TypeBoolean, "", false, nil},
	{"computers", "screen_in", "Screen size", catalog.TypeDecimal, "in", true, nil},
	{"laptops", "processor", "Processor", catalog.TypeEnum, "", true, []string{
		"m-class-8", "m-class-10", "x86-i5", "x86-i7", "x86-r7"}},
	{"laptops", "memory_gb", "Memory", catalog.TypeInteger, "GB", true, nil},
	{"laptops", "touchscreen", "Touchscreen", catalog.TypeBoolean, "", false, nil},
	{"monitors", "refresh_hz", "Refresh rate", catalog.TypeInteger, "Hz", false, nil},
	{"keyboards", "layout", "Layout", catalog.TypeEnum, "", false, []string{
		"us", "uk", "it", "de"}},
	{"phones", "os", "Operating system", catalog.TypeEnum, "", true, []string{"ios", "android"}},
	{"smartphones", "five_g", "5G", catalog.TypeBoolean, "", false, nil},
	{"headphones", "noise_cancelling", "Noise cancelling", catalog.TypeBoolean, "", false, nil},
	{"speakers", "power_w", "Output power", catalog.TypeInteger, "W", false, nil},

	{"fashion", "fabric", "Fabric", catalog.TypeEnum, "", true, []string{
		"cotton", "linen", "polyester", "wool", "leather", "denim", "canvas"}},
	{"mens", "fit", "Fit", catalog.TypeEnum, "", false, []string{"slim", "regular", "relaxed"}},
	{"womens", "silhouette", "Silhouette", catalog.TypeEnum, "", false, []string{
		"fitted", "a-line", "oversized"}},
	{"fashion", "waterproof", "Waterproof", catalog.TypeBoolean, "", false, nil},

	{"home", "material", "Material", catalog.TypeEnum, "", true, []string{"oak", "walnut", "steel",
		"glass", "plastic", "cast-iron", "ceramic"}},
	{"furniture", "width_cm", "Width", catalog.TypeInteger, "cm", true, nil},
	{"furniture", "height_cm", "Height", catalog.TypeInteger, "cm", false, nil},
	{"chairs", "ergonomic", "Ergonomic", catalog.TypeBoolean, "", false, nil},
	{"cookware", "dishwasher_safe", "Dishwasher safe", catalog.TypeBoolean, "", false, nil},
	{"appliances", "appliance_watts", "Power", catalog.TypeInteger, "W", false, nil},

	{"books", "author", "Author", catalog.TypeText, "", true, nil},
	{"books", "pages", "Pages", catalog.TypeInteger, "", true, nil},
	{"books", "language", "Language", catalog.TypeEnum, "", false, []string{
		"en", "it", "de", "fr"}},
}

var brands = map[string][]string{
	"tech":    {"Nordlux", "Helix", "Orbitron", "Kestrel", "Pixelforge"},
	"fashion": {"Marlowe", "Tidewear", "Northgate", "Atelier Nine"},
	"home":    {"Hearthwood", "Fjordhaus", "Kiln & Co"},
	"books":   {"Lantern Press", "Paperkite"},
}

var tenantNames = []struct{ slug, name, currency string }{
	{"atlas", "Atlas Market", "EUR"},
	{"bluebird", "Bluebird Bazaar", "USD"},
	{"cedar", "Cedar Exchange", "GBP"},
	{"dune", "Dune Depot", "EUR"},
}

var sellerNames = []struct {
	legal, given, family string
}{
	{"Brightside Electronics GmbH", "", ""}, {"", "Maria", "Rossi"}, {"Northwind Traders Ltd", "",
		""},
	{"", "Jun", "Takahashi"}, {"Green Fox Books", "", ""}, {"", "Amara", "Okafor"},
	{"Hearth & Home Supply", "", ""}, {"", "Lukas", "Weber"}, {"Pixel Parts Co", "", ""}, {
		"", "Elena", "Petrova"},
	{"Second Spin Refurbished", "", ""}, {"", "Tomas", "Novak"},
}
