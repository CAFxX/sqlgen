// Package orders owns what a buyer is about to buy and what a buyer bought: the cart (one open per
// buyer, with a revision that every change moves on), the checkout's idempotency, and the order,
// split into one suborder per seller, each line a snapshot of what it cost.
//
// A checkout is the steps of several modules in one pipeline (internal/app): this module's own are
// the guards that the key is new and the cart is as the buyer saw it (which locks it), and the
// statement that places the order, its suborders, its lines and its first event from one reading
// of the cart and of the prices (pricing.PricedOffers, pricing.Redeemed), and closes the cart,
// when every line can be ordered and is held (inventory.Holding), the coupon takes something off
// and the total is the amount the buyer agreed to pay. The lines never come back to Go: inventory
// reserves the cart's Demand, a query, in the same pipeline.
//
// Composition idioms (the same in every module; see ARCHITECTURE.md, "Composition"): operations are
// methods of Ops, a tenant-bound view of a shared pipeline, and queue typed steps whose futures
// cross modules; the orchestrator owns the transaction. The buyer is a party id the caller took
// from the session, like the tenant: nothing here takes it from a request.
package orders

import (
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders/internal/ordersdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "orders", FS: migrations, Dir: "migrations"}
}

type (
	Cart       = ordersdb.Cart
	CartLine   = ordersdb.CartLine
	CartTotal  = ordersdb.CartTotal
	Order      = ordersdb.Order
	Suborder   = ordersdb.Suborder
	OrderLine  = ordersdb.OrderLine
	OrderEvent = ordersdb.OrderEvent
)

// Conclusion is how a placed order ends: it is concluded once.
type Conclusion string

const (
	// Paid: the payment of the order was captured.
	Paid Conclusion = "paid"
	// Canceled: the order's payment ended without money; nothing is owed and nothing will ship.
	Canceled Conclusion = "canceled"
)

// The bounds of the module; the database states the first two as well.
const (
	// MaxCartLines bounds the lines of a cart, and so of an order.
	MaxCartLines = 100
	// MaxLineQuantity bounds the quantity of a line.
	MaxLineQuantity = 1000
	// MaxUnitPriceMinor is the highest unit price a line can be ordered at: with the two bounds
	// above it keeps every total of an order far inside a bigint.
	MaxUnitPriceMinor = 1_000_000_000_000
	// MaxDueMinor bounds what an order costs: MaxCartLines lines of MaxLineQuantity units at
	// MaxUnitPriceMinor.
	MaxDueMinor = MaxCartLines * MaxLineQuantity * MaxUnitPriceMinor
	// MaxReturns bounds the returns the buyer can ask for of one suborder, expired ones included
	// (the database holds a shipment to it: shipments_returns_within_limit).
	MaxReturns = 3
	// MaxOrderEvents bounds the events of an order its page shows, the oldest first: it was placed
	// and concluded, and each of its suborders (one per line at most) shipped, delivered and had
	// MaxReturns returns asked for and refunded, or was canceled and refunded. An order never has
	// more, so the page shows all of its history.
	MaxOrderEvents = 2 + (2+2*MaxReturns)*MaxCartLines
	// PaymentWindow is how long a placed order's stock is held for its payment.
	PaymentWindow = 30 * time.Minute
)

// ErrBad is the error of a value no request can be made of.
var ErrBad = errors.New("orders: bad value")

func bad(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBad, fmt.Sprintf(format, args...))
}

// ErrKeyReused is the error of a checkout under a key that placed an order for another request.
var ErrKeyReused = errors.New("orders: the idempotency key placed an order for another request")

// The errors with which the placement's refusals roll the checkout back (AsRefusal types them).
var (
	errUnorderable  = errors.New("orders: a line of the cart cannot be ordered")
	errCouponIdle   = errors.New("orders: the coupon takes nothing off the cart")
	errPriceChanged = errors.New("orders: the cart costs another amount than the buyer agreed to")
)

// PriceChangedError is the PriceChanged refusal with what the cart costs now (Due): the amount a
// new request of the buyer's would agree to pay. AsRefusal reads it as PriceChanged.
type PriceChangedError struct{ Due Money }

func (e *PriceChangedError) Error() string {
	return fmt.Sprintf("%v: it costs %v now", errPriceChanged, e.Due)
}

// Is matches the PriceChanged refusal.
func (e *PriceChangedError) Is(target error) bool { return target == errPriceChanged }

// Repriced is the PriceChanged refusal with the amount t says the cart costs now, or without one
// (the refusal alone) when a line of t cannot be ordered.
func Repriced(t CartTotal) error {
	due, err := NewMoney(t.TotalMinor, t.Currency)
	if !t.Orderable || err != nil {
		return errPriceChanged
	}
	return &PriceChangedError{Due: due}
}

// Refusal is a reason the module refused a step, as the use case reads it from the error of its
// pipeline (or of its Try block).
type Refusal int

const (
	// CartChanged: the buyer's open cart is not at the revision of the request (it changed, or it
	// was checked out, since the buyer saw it).
	CartChanged Refusal = iota + 1
	// EmptyCart: the cart has no line.
	EmptyCart
	// Unorderable: a line of the cart is not on sale, its product was retired, it has no price,
	// its price is over MaxUnitPriceMinor, or it is not held for the checkout.
	Unorderable
	// CouponIdle: the coupon takes nothing off the cart (it is of a seller none of whose listings
	// is in it, or what it applies to costs nothing).
	CouponIdle
	// KeyReused: the key placed an order for another request (ErrKeyReused).
	KeyReused
	// NotOnSale: a listing put in the cart is not on sale.
	NotOnSale
	// CartFull: the cart has MaxCartLines lines already.
	CartFull
	// PriceChanged: the cart costs another amount than the request agreed to pay (the error is a
	// *PriceChangedError, which says the amount, when the use case read it).
	PriceChanged
)

const (
	labelKeyUsed     = "orders: the key is new"
	labelCartChanged = "orders: the cart is as the buyer saw it"
	labelEmpty       = "orders: the cart has lines"
	labelNotOnSale   = "orders: the listing is on sale"
	labelConclude    = "orders: the order is placed and not concluded"
)

// RuleReadCommitted is the label of the assertion that fails a checkout in a transaction that is
// not READ COMMITTED (platform.AssertionLabel recognises it): its guards follow the lock of the
// cart and must read what the writer they waited for committed.
const RuleReadCommitted = "orders rules run read committed"

// AsRefusal reports which refusal err is, when it is one.
func AsRefusal(err error) (Refusal, bool) {
	switch {
	case errors.Is(err, ErrKeyReused):
		return KeyReused, true
	case errors.Is(err, errUnorderable):
		return Unorderable, true
	case errors.Is(err, errCouponIdle):
		return CouponIdle, true
	case errors.Is(err, errPriceChanged):
		return PriceChanged, true
	}
	switch platform.AssertionLabel(err) {
	case labelCartChanged:
		return CartChanged, true
	case labelEmpty:
		return EmptyCart, true
	case labelNotOnSale:
		return NotOnSale, true
	}
	if platform.Constraint(err) == "carts_lines_within_bound" {
		return CartFull, true
	}
	return 0, false
}

// IdempotencyKey is the buyer's name for one request, a checkout or a return: 1 to 64 letters,
// digits and . _ : -, starting with a letter or digit (a UUID is one). The zero value is none.
type IdempotencyKey struct{ s string }

var idempotencyKey = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`)

// String is the key as given.
func (k IdempotencyKey) String() string { return k.s }

// ParseIdempotencyKey checks a key.
func ParseIdempotencyKey(s string) (IdempotencyKey, error) {
	if !idempotencyKey.MatchString(s) {
		return IdempotencyKey{}, bad("%q is not an idempotency key", s)
	}
	return IdempotencyKey{s}, nil
}

// Money is an amount in the marketplace's currency: integer minor units (0 to MaxDueMinor) and the
// currency's ISO 4217 code. The zero value is none.
type Money struct {
	minor    int64
	currency string
}

var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

// NewMoney checks an amount.
func NewMoney(minor int64, currency string) (Money, error) {
	switch {
	case minor < 0 || minor > MaxDueMinor:
		return Money{}, bad("an amount of %d minor units (0 to %d)", minor, int64(MaxDueMinor))
	case !currencyCode.MatchString(currency):
		return Money{}, bad("%q is not a currency code", currency)
	}
	return Money{minor, currency}, nil
}

// Minor is the amount in minor units.
func (m Money) Minor() int64 { return m.minor }

// Currency is the currency's code.
func (m Money) Currency() string { return m.currency }

func (m Money) String() string { return fmt.Sprintf("%d %s", m.minor, m.currency) }

// Request is a valid checkout request: the buyer's key for it, the revision of the cart the buyer
// saw, the coupon, if any, and the amount the buyer was shown and agreed to pay (CartTotal's
// total_minor of that revision and coupon). Two requests are the same when all four are.
type Request struct {
	key      IdempotencyKey
	revision int64
	coupon   *pricing.CouponCode
	due      Money
}

// NewRequest makes a request; coupon nil is none.
func NewRequest(key IdempotencyKey, revision int64, coupon *pricing.CouponCode,
	due Money) (Request, error) {
	switch {
	case key == IdempotencyKey{}:
		return Request{}, bad("a request without an idempotency key")
	case revision < 1:
		return Request{}, bad("cart revision %d", revision)
	case due == Money{}:
		return Request{}, bad("a request without the amount to pay")
	}
	r := Request{key: key, revision: revision, due: due}
	if coupon != nil {
		c := *coupon
		r.coupon = &c
	}
	return r, nil
}

// Key is the request's idempotency key.
func (r Request) Key() IdempotencyKey { return r.key }

// Due is the amount the buyer was shown and agreed to pay: what an order placed for the request
// costs.
func (r Request) Due() Money { return r.due }

// Coupon is the request's coupon: nil when it has none.
func (r Request) Coupon() *pricing.CouponCode {
	if r.coupon == nil {
		return nil
	}
	c := *r.coupon
	return &c
}

// fingerprint is what the order placed for the request records of it: SHA-256 of its parts, each
// unambiguous (a revision and an amount are digits, a coupon and a currency code have no NUL).
func (r Request) fingerprint() []byte {
	var code pricing.CouponCode
	if r.coupon != nil {
		code = *r.coupon
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "checkout/2\x00%d\x00%s\x00%d\x00%s", r.revision, code,
		r.due.minor, r.due.currency))
	return sum[:]
}

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *ordersdb.Pipeline
	tenant platform.TenantID
}

// In returns the orders operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{ordersdb.WrapPipeline(p), tenant}
}

// ---- The cart ----

// PutInCart sets the quantity (1 to MaxLineQuantity) of a listing in the buyer's open cart (opened
// if the buyer has none) and returns the cart's new revision. NotOnSale if the listing is not on
// sale, CartFull if it is a new line of a cart that has MaxCartLines.
func (o Ops) PutInCart(buyer, listing int64, quantity int) (*sqlgen.RowFuture[int64], error) {
	if quantity < 1 || quantity > MaxLineQuantity {
		return nil, bad("a quantity of %d (1 to %d)", quantity, MaxLineQuantity)
	}
	revision := o.pl.TouchCart(int64(o.tenant), buyer)
	o.pl.PutLine(int64(o.tenant), buyer, int32(quantity),
		sellers.PublishedOffers(o.tenant, sellers.PriceRange{}), listing).AssertFound().Label(
		labelNotOnSale)
	return revision, nil
}

// RemoveFromCart takes a listing out of the buyer's open cart (nothing is wrong if it is not in it)
// and returns the cart's new revision.
func (o Ops) RemoveFromCart(buyer, listing int64) *sqlgen.RowFuture[int64] {
	revision := o.pl.TouchCart(int64(o.tenant), buyer)
	o.pl.RemoveLine(int64(o.tenant), buyer, listing)
	return revision
}

// Cart reads the buyer's open cart: no row when the buyer has none.
func (o Ops) Cart(buyer int64) *sqlgen.RowFuture[Cart] {
	return o.pl.CartOf(int64(o.tenant), buyer)
}

// CartLines reads the lines of the buyer's open cart (at most MaxCartLines), by listing, with
// what each costs now and whether its seller can promise its quantity.
func (o Ops) CartLines(buyer int64) *sqlgen.SliceFuture[CartLine] {
	return o.pl.CartLines(o.cartOffers(buyer), inventory.Availability(o.tenant), MaxCartLines)
}

// CartTotal reads what the buyer's open cart costs now, with the coupon (nil: none) when the buyer
// could redeem it: the amount a checkout of the cart with that coupon charges, which its request
// names.
func (o Ops) CartTotal(buyer int64, coupon *pricing.CouponCode) *sqlgen.RowFuture[CartTotal] {
	return o.pl.CartTotal(tenants.Currency(o.tenant), ordersdb.PricedCartQuery(o.cartOffers(buyer),
		pricing.Redeemable(o.tenant, coupon, buyer)))
}

// cartOffers is what the lines of the buyer's open cart cost now, by the database's clock.
func (o Ops) cartOffers(buyer int64) sqlgen.Query {
	return ordersdb.CartOffersQuery(int64(o.tenant), buyer,
		pricing.PricedOffers(o.tenant, pricing.Now()), MaxUnitPriceMinor,
		catalog.SellableVariants(o.tenant))
}

// ---- Checkout ----

// Checkout is a checkout of the buyer's cart under way in a pipeline.
type Checkout struct {
	o       Ops
	buyer   int64
	request Request
}

// Checkout queues the guards of a checkout: the key placed no order yet (a failure that is not a
// refusal: the order it placed is the answer), the buyer's open cart is at the request's revision
// (CartChanged), which locks it until the transaction ends, and it has lines (EmptyCart). Whether
// each line can be ordered is Place's to say, on the one reading of the cart it places.
//
// The lock of the cart is what checkouts of one cart take turns on: of two twins (a request and
// its retry, or two submissions of one form) the second waits for the first, and then finds the
// cart checked out (CartChanged): the read of the order placed under the key that follows, in a
// statement of its own, finds the first's order (READ COMMITTED: it sees what the first
// committed). So does any other checkout of the cart. A checkout under a key that placed an order
// fails the guard of the key first, without waiting: the order is the answer, or KeyReused if it
// was placed for another request (one of the cart the buyer opened next would otherwise reach the
// order's unique key, an error, not an answer).
func (o Ops) Checkout(buyer int64, r Request) Checkout {
	tenant := int64(o.tenant)
	platform.RequireReadCommitted(o.pl.Runtime(), RuleReadCommitted)
	o.pl.KeyUsed(tenant, buyer, r.key.s).AssertRows(0).Label(labelKeyUsed)
	o.pl.LockCart(tenant, buyer, r.revision).AssertFound().Label(labelCartChanged)
	o.pl.CartEmpty(tenant, buyer).AssertRows(0).Label(labelEmpty)
	return Checkout{o, buyer, r}
}

// Reference is the checkout's reference for a coupon's redemption.
func (c Checkout) Reference() pricing.CheckoutReference {
	ref, err := pricing.ParseCheckoutReference(c.name())
	if err != nil {
		panic(err) // a key of at most 64 characters and a party id make at most 93
	}
	return ref
}

// Holder is who the checkout's stock is held for.
func (c Checkout) Holder() inventory.Holder {
	h, err := inventory.NewHolder(c.name())
	if err != nil {
		panic(err) // as Reference
	}
	return h
}

// name is the checkout's name in other modules: the buyer and the key, which place one order.
func (c Checkout) name() string { return fmt.Sprintf("checkout:%d:%s", c.buyer, c.request.key.s) }

// Demand is what the cart asks of inventory, as Reserve reads it (see contract.go).
func (c Checkout) Demand() sqlgen.Query { return Demand(c.o.tenant, c.buyer) }

// Place queues what makes the order, after the steps of the other modules: the statement that
// places the order, its suborders, its lines and its first event, priced now with the coupon that
// pricing redeemed for Reference earlier in the pipeline, and closes the cart; and the refusal
// its row says, if any, which rolls the checkout back: Unorderable (a line cannot be ordered, or
// inventory holds less of it for Holder than the cart asks), CouponIdle (the request's coupon takes
// nothing off), PriceChanged (the total is not the request's amount). It returns the order's id.
func (c Checkout) Place() *sqlgen.RowFuture[*int64] {
	tenant := c.o.tenant
	coupon := pricing.Redeemed(tenant, c.request.coupon, c.Reference())
	due := c.request.due
	placed := c.o.pl.Place(ordersdb.PricedCartQuery(c.o.cartOffers(c.buyer), coupon), coupon,
		inventory.Holding(tenant, c.Holder()), tenants.Currency(tenant), due.minor, due.currency,
		int64(tenant), c.buyer, c.request.key.s, c.request.fingerprint())
	why := ordersdb.PlaceWhere(placed)
	refuse := func(err error) func(*sqlgen.Pipeline) {
		return func(p *sqlgen.Pipeline) { p.Abort(err) }
	}
	c.o.pl.Runtime().If(why.Unorderable(), refuse(errUnorderable)).
		ElseIf(why.CouponIdle(), refuse(errCouponIdle)).
		ElseIf(why.PriceChanged(), refuse(errPriceChanged))
	return placed
}

// PlacedFor reads the order the buyer placed under the request's key (no row when there is none),
// and fails the pipeline with ErrKeyReused when it was placed for another request: the database
// compares the request's fingerprint with the one the order records.
func (o Ops) PlacedFor(buyer int64, r Request) *sqlgen.RowFuture[Order] {
	placed := o.pl.PlacedUnder(int64(o.tenant), buyer, r.key.s)
	o.pl.Runtime().If(ordersdb.PlacedUnderWhere(placed).OtherRequest(r.fingerprint()),
		func(p *sqlgen.Pipeline) { p.Abort(ErrKeyReused) })
	return placed
}

// ---- Orders ----

// Order reads the buyer's order: no row when the buyer has none of that id.
func (o Ops) Order(buyer int64, order platform.PublicID) *sqlgen.RowFuture[Order] {
	return o.pl.OrderOf(int64(o.tenant), buyer, order)
}

// Suborders reads the suborders of the buyer's order, by seller (at most MaxCartLines: one per
// line at most).
func (o Ops) Suborders(buyer int64, order platform.PublicID) *sqlgen.SliceFuture[Suborder] {
	return o.pl.SubordersOf(int64(o.tenant), buyer, order, MaxCartLines)
}

// Lines reads the lines of the buyer's order, by listing (at most MaxCartLines: the order's
// line_count bounds them).
func (o Ops) Lines(buyer int64, order platform.PublicID) *sqlgen.SliceFuture[OrderLine] {
	return o.pl.LinesOf(int64(o.tenant), buyer, order, MaxCartLines)
}

// Events reads the history of the buyer's order, oldest first (at most MaxOrderEvents).
func (o Ops) Events(buyer int64, order platform.PublicID) *sqlgen.SliceFuture[OrderEvent] {
	return o.pl.EventsOf(int64(o.tenant), buyer, order, MaxOrderEvents)
}

// Conclude ends the placed order that order names (a query with a column order_id, as
// payments.CheckoutOf is) and appends the event that says so. It must be placed: an order that was
// concluded already fails the pipeline.
func (o Ops) Conclude(order sqlgen.Query, c Conclusion) *sqlgen.ExecFuture {
	return o.pl.Conclude(string(c), int64(o.tenant), order).AssertRows(1).Label(labelConclude)
}

// Happening is something that happened to one seller's part of a paid order.
type Happening string

const (
	// Shipped: the seller sent it.
	Shipped Happening = "shipped"
	// Delivered: it arrived.
	Delivered Happening = "delivered"
	// SuborderCanceled: it will not ship (the seller canceled, or did not ship in time).
	SuborderCanceled Happening = "suborder_canceled"
	// ReturnRequested: the buyer asked to send units of it back.
	ReturnRequested Happening = "return_requested"
	// Refunded: money of it was returned to the buyer.
	Refunded Happening = "refunded"
)

// Record appends what happened to the suborder that suborder names (a query with the columns
// tenant_id and suborder_id, of one row: SuborderNamed, or what another module knows of it) to its
// order's history, or fails the pipeline when it names none. The writers of one order's history
// take turns on the order's row until their transactions end, and number their events after each
// other's (READ COMMITTED; at a stricter isolation two writers collide and one fails).
func (o Ops) Record(suborder sqlgen.Query, h Happening) {
	o.pl.LockOrderOf(int64(o.tenant), suborder)
	o.pl.Record(string(h), int64(o.tenant), suborder).AssertRows(1)
}

// RecordEach is Record of each of the suborders (the text of a bigint[] of their ids, a value the
// pipeline may compute), of none when it is empty.
func (o Ops) RecordEach(suborders sqlgen.Arg[string], h Happening) {
	among := ordersdb.AmongArg(suborders)
	o.pl.LockOrderOf(int64(o.tenant), Suborders(), among)
	o.pl.Record(string(h), int64(o.tenant), Suborders(), among)
}

// ItemCount reads how many things the order that order names (a query with a column order_id)
// bought, by variant and seller: the number of reservations made for it.
func (o Ops) ItemCount(order sqlgen.Query) *sqlgen.RowFuture[int64] {
	return o.pl.ItemCount(int64(o.tenant), order)
}
