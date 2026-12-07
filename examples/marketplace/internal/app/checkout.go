package app

import (
	"context"
	"database/sql"
	"errors"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/runtime"
)

// The buying side: a buyer's cart and the checkout that turns it into an order. The buyer is the
// party id of the session, like the tenant. Every use case is one transaction in one round trip.

// PutInCart sets the quantity of a listing in the buyer's cart and returns the cart's new revision
// (what the buyer's checkout names): orders.NotOnSale, orders.CartFull (orders.AsRefusal).
func (a *App) PutInCart(ctx context.Context, tenant platform.TenantID, buyer, listing int64,
	quantity int) (revision int64, err error) {
	var rev *runtime.RowFuture[int64]
	err = a.db.Write(ctx, tenant, func(p *runtime.Pipeline) error {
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
	var rev *runtime.RowFuture[int64]
	err = a.db.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		rev = orders.In(p, tenant).RemoveFromCart(buyer, listing)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return rev.Get()
}

// CartPage is what the cart page shows: the cart (its revision is what a checkout of what the buyer
// sees names) and its lines, priced now.
type CartPage struct {
	Cart  orders.Cart
	Lines []orders.CartLine
}

// Cart reads the buyer's open cart on one snapshot: ErrNotFound when the buyer has none.
func (a *App) Cart(ctx context.Context, tenant platform.TenantID, buyer int64) (CartPage, error) {
	var (
		cart  *runtime.RowFuture[orders.Cart]
		lines *runtime.SliceFuture[orders.CartLine]
	)
	err := a.db.Read(ctx, tenant, func(p *runtime.Pipeline) error {
		ord := orders.In(p, tenant)
		cart, lines = ord.Cart(buyer).AssertFound().Label(theCart), ord.CartLines(buyer)
		return nil
	})
	if err != nil {
		return CartPage{}, notFound(err)
	}
	var page CartPage
	if page.Cart, err = cart.Get(); err != nil {
		return CartPage{}, err
	}
	page.Lines, err = lines.Get()
	return page, err
}

// Placed is the answer to a checkout: the order placed for the request, and whether an earlier
// checkout of the same request (a retry, or a twin that ran at the same time) placed it.
type Placed struct {
	Order    orders.Order
	Replayed bool
}

// Checkout places the order of the buyer's cart for the request, in one transaction and one round
// trip. Its script:
//
//  1. in a block (p.Try): orders guards that the key is new and that the cart is as the buyer saw
//     it, and locks it (twins of a request take turns from here); pricing redeems the coupon;
//     inventory holds the cart's demand for the payment window; orders places the order, its
//     suborders and its lines, and closes the cart;
//  2. orders reads the order placed under the key.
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
// orders.AsRefusal (CartChanged, EmptyCart, Unorderable, CouponIdle, KeyReused), pricing.AsRefusal
// (CouponUnavailable, PartyLimitReached), inventory.AsRefusal (OutOfStock).
//
// Payment is not part of it: the hold lasts orders.PaymentWindow, and the seam for a payment step
// (a DBOS workflow, or an outbox read by one) is the order this returns.
func (a *App) Checkout(ctx context.Context, tenant platform.TenantID, buyer int64,
	r orders.Request) (Placed, error) {
	var c checkout
	err := a.db.Write(ctx, tenant, func(p *runtime.Pipeline) (err error) {
		c, err = queueCheckout(p, tenant, buyer, r)
		return err
	})
	if err != nil {
		return Placed{}, err
	}
	o, err := c.order.Get()
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return Placed{}, c.placing.Err() // the refusal that rolled the block back
	case err != nil:
		return Placed{}, err
	case !r.PlacedBy(o):
		return Placed{}, orders.ErrKeyReused
	}
	return Placed{Order: o, Replayed: c.placing.Err() != nil}, nil
}

// checkout is a checkout queued: the block that places the order, and the read of the order placed
// under the key after it.
type checkout struct {
	placing *runtime.Try[*runtime.Pipeline]
	order   *runtime.RowFuture[orders.Order]
}

// queueCheckout queues the script of Checkout.
func queueCheckout(p *runtime.Pipeline, tenant platform.TenantID, buyer int64,
	r orders.Request) (c checkout, err error) {
	c.placing = p.Try(func(p *runtime.Pipeline) {
		placing := orders.In(p, tenant).Checkout(buyer, r)
		if code, ok := r.Coupon(); ok {
			pricing.In(p, tenant).Redeem(code, runtime.Val(buyer), placing.Reference())
		}
		_, err = inventory.In(p, tenant).Reserve(placing.Holder(), orders.PaymentWindow,
			placing.Demand())
		placing.Place()
	})
	c.order = orders.In(p, tenant).PlacedUnder(buyer, r.Key())
	return c, err
}

// OrderPage is what the page of an order shows.
type OrderPage struct {
	Order     orders.Order
	Suborders []orders.Suborder
	Lines     []orders.OrderLine
}

// Order reads the buyer's order on one snapshot: ErrNotFound when the buyer has none of that id.
func (a *App) Order(ctx context.Context, tenant platform.TenantID, buyer int64,
	id platform.PublicID) (OrderPage, error) {
	var (
		order     *runtime.RowFuture[orders.Order]
		suborders *runtime.SliceFuture[orders.Suborder]
		lines     *runtime.SliceFuture[orders.OrderLine]
	)
	err := a.db.Read(ctx, tenant, func(p *runtime.Pipeline) error {
		ord := orders.In(p, tenant)
		order = ord.Order(buyer, id).AssertFound().Label(theOrder)
		suborders, lines = ord.Suborders(buyer, id), ord.Lines(buyer, id)
		return nil
	})
	if err != nil {
		return OrderPage{}, notFound(err)
	}
	var page OrderPage
	if page.Order, err = order.Get(); err != nil {
		return OrderPage{}, err
	}
	if page.Suborders, err = suborders.Get(); err != nil {
		return OrderPage{}, err
	}
	page.Lines, err = lines.Get()
	return page, err
}
