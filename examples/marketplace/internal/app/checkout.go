package app

import (
	"context"
	"database/sql"
	"errors"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
)

// The buying side: a buyer's cart and the checkout that turns it into an order. The buyer is the
// party id of the session, like the tenant. Every use case is one transaction in one round trip,
// and so is every refusal: one of the checkout's block is rolled back to its savepoint, and one
// that fails the whole transaction (a constraint, or an assertion of a change of the cart) is
// rolled back by the batch's COMMIT.

// PutInCart sets the quantity of a listing in the buyer's cart and returns the cart's new revision
// (what the buyer's checkout names): orders.NotOnSale, orders.CartFull (orders.AsRefusal).
func (a *App) PutInCart(ctx context.Context, tenant platform.TenantID, buyer, listing int64,
	quantity int) (revision int64, err error) {
	var rev *sqlgen.RowFuture[int64]
	err = a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		rev, err = orders.In(p, tenant).PutInCart(buyer, listing, quantity)
		return err
	})
	if err != nil {
		return 0, err
	}
	return rev.Get()
}

// RemoveFromCart takes a listing out of the buyer's cart and returns the cart's new revision.
func (a *App) RemoveFromCart(ctx context.Context, tenant platform.TenantID, buyer,
	listing int64) (revision int64, err error) {
	var rev *sqlgen.RowFuture[int64]
	err = a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		rev = orders.In(p, tenant).RemoveFromCart(buyer, listing)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return rev.Get()
}

// CartPage is what the cart page shows: the cart, its lines priced now, and what it costs with the
// coupon the buyer entered. A checkout of what the buyer sees names the cart's revision, the
// coupon and the total (orders.NewRequest).
type CartPage struct {
	Cart  orders.Cart
	Lines []orders.CartLine
	Total orders.CartTotal
}

// Cart reads the buyer's open cart on one snapshot, priced with the coupon (nil: none) when the
// buyer could redeem it: ErrNotFound when the buyer has none.
func (a *App) Cart(ctx context.Context, tenant platform.TenantID, buyer int64,
	coupon *pricing.CouponCode) (CartPage, error) {
	var (
		cart  *sqlgen.RowFuture[orders.Cart]
		lines *sqlgen.SliceFuture[orders.CartLine]
		total *sqlgen.RowFuture[orders.CartTotal]
	)
	err := a.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		ord := orders.In(p, tenant)
		cart, lines = ord.Cart(buyer).AssertFound().Label(theCart), ord.CartLines(buyer)
		total = ord.CartTotal(buyer, coupon)
		return nil
	})
	if err != nil {
		return CartPage{}, notFound(err)
	}
	page := CartPage{Cart: platform.Get(&err, cart), Lines: platform.Get(&err, lines),
		Total: platform.Get(&err, total)}
	return page, err
}

// Placed is the answer to a checkout: the order placed for the request, its payment, and whether an
// earlier checkout of the same request (a retry, or a twin that ran at the same time) placed it.
type Placed struct {
	Order    orders.Order
	Payment  platform.PublicID // what Payments.Attempt and the provider's notifications name
	Replayed bool
}

// Checkout places the order of the buyer's cart for the request, in one transaction and one round
// trip. Its script:
//
//  1. in a block (p.Try): orders guards that the key is new and that the cart is as the buyer saw
//     it, and locks it (twins of a request take turns from here); pricing redeems the coupon;
//     inventory holds the cart's demand for the payment window; orders places the order, its
//     suborders, its lines and its first event, and closes the cart, if every line is held and
//     the total is the request's amount; payments opens the order's payment, for that total in
//     the currency the buyer agreed to, and enqueues the durable workflow that takes it;
//  2. orders reads the order placed under the key, and fails the transaction with KeyReused when
//     it was placed for another request (the database compares their fingerprints); payments
//     reads its payment and, when no order was found, orders reads what the cart costs now (for
//     PriceChanged to say).
//
// The block is where a failure is a business answer, not an error: a retry fails the guard that the
// key is new, a twin that waited for the first finds the cart checked out, and the read after the
// block finds the order the first placed (the block's writes undone, it leaves nothing behind).
// Everything inside it is all or nothing: an order without its hold, or with a coupon that was not
// redeemed, is never placed. A coupon or the stock is not a business choice to drop (an order that
// silently lost its coupon, or a part of its lines, is not what the buyer saw): they are inside the
// block, not blocks of their own.
//
// It returns the order (Replayed when it was placed before), or the refusal of a module:
// orders.AsRefusal (CartChanged, EmptyCart, Unorderable, CouponIdle, KeyReused, PriceChanged: an
// *orders.PriceChangedError with what the cart costs now, read after the block), pricing.AsRefusal
// (CouponUnavailable, PartyLimitReached), inventory.AsRefusal (OutOfStock).
//
// Taking the money is not part of it (a provider cannot be called inside a transaction): the hold
// lasts orders.PaymentWindow, and the workflow enqueued with the order (internal/payflow) calls
// Payments.Attempt until the payment this returns is final.
func (a *App) Checkout(ctx context.Context, tenant platform.TenantID, buyer int64,
	r orders.Request) (Placed, error) {
	var c checkout
	err := a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) (err error) {
		c, err = queueCheckout(p, tenant, buyer, r)
		return err
	})
	if err != nil {
		return Placed{}, err
	}
	o, err := c.order.Get()
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return Placed{}, c.refusal()
	case err != nil:
		return Placed{}, err
	}
	payment, err := c.payment.Get()
	if err != nil {
		return Placed{}, err
	}
	return Placed{Order: o, Payment: payment, Replayed: c.placing.Err() != nil}, nil
}

// checkout is a checkout queued: the block that places the order, the reads of the order placed
// under the key and of its payment after it and, when there is none, the read of what the cart
// costs now.
type checkout struct {
	placing *sqlgen.Try[*sqlgen.Pipeline]
	order   *sqlgen.RowFuture[orders.Order]
	payment *sqlgen.RowFuture[platform.PublicID]
	total   *sqlgen.RowFuture[orders.CartTotal]
}

// refusal is the answer of a checkout that placed no order: the refusal that rolled the block back,
// with what the cart costs now when it is PriceChanged.
func (c checkout) refusal() error {
	err := c.placing.Err()
	if err == nil {
		return errors.New("app: a checkout placed no order and was not refused")
	}
	if r, _ := orders.AsRefusal(err); r == orders.PriceChanged {
		if t, terr := c.total.Get(); terr == nil {
			return orders.Repriced(t)
		}
	}
	return err
}

// queueCheckout queues the script of Checkout.
func queueCheckout(p *sqlgen.Pipeline, tenant platform.TenantID, buyer int64,
	r orders.Request) (c checkout, err error) {
	placed := orders.PlacedOrder(tenant, buyer, r.Key())
	c.placing = p.Try(func(p *sqlgen.Pipeline) {
		placing := orders.In(p, tenant).Checkout(buyer, r)
		if code := r.Coupon(); code != nil {
			pricing.In(p, tenant).Redeem(*code, sqlgen.Val(buyer), placing.Reference())
		}
		_, err = inventory.In(p, tenant).Reserve(placing.Holder(), orders.PaymentWindow,
			placing.Demand())
		placing.Place()
		pay := payments.In(p, tenant)
		pay.Open(placed, r.Due().Currency(), string(placing.Holder()), orders.PaymentWindow)
		pay.HandOver(placed)
	})
	c.order = orders.In(p, tenant).PlacedFor(buyer, r)
	c.payment = payments.In(p, tenant).Of(placed)
	p.If(c.order.NotFound(), func(p *sqlgen.Pipeline) {
		c.total = orders.In(p, tenant).CartTotal(buyer, r.Coupon())
	})
	return c, err
}

// OrderPage is what the page of an order shows: the order, its suborders, its lines and its
// history.
type OrderPage struct {
	Order     orders.Order
	Suborders []orders.Suborder
	Lines     []orders.OrderLine
	Events    []orders.OrderEvent
}

// Order reads the buyer's order on one snapshot: ErrNotFound when the buyer has none of that id.
func (a *App) Order(ctx context.Context, tenant platform.TenantID, buyer int64,
	id platform.PublicID) (OrderPage, error) {
	var (
		order     *sqlgen.RowFuture[orders.Order]
		suborders *sqlgen.SliceFuture[orders.Suborder]
		lines     *sqlgen.SliceFuture[orders.OrderLine]
		events    *sqlgen.SliceFuture[orders.OrderEvent]
	)
	err := a.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		ord := orders.In(p, tenant)
		order = ord.Order(buyer, id).AssertFound().Label(theOrder)
		suborders, lines = ord.Suborders(buyer, id), ord.Lines(buyer, id)
		events = ord.Events(buyer, id)
		return nil
	})
	if err != nil {
		return OrderPage{}, notFound(err)
	}
	page := OrderPage{Order: platform.Get(&err, order), Suborders: platform.Get(&err, suborders),
		Lines: platform.Get(&err, lines), Events: platform.Get(&err, events)}
	return page, err
}
