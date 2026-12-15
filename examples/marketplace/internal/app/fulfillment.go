package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Fulfillment is what becomes of paid orders: a seller ships, or cancels, its part of one, the
// buyer sends units back and the seller receives them, and what is not shipped or received in time
// is canceled or expired (Sweep). Each is one transaction, one round trip, and of any number of
// steps of one shipment or return that it cannot all take, one is made.
//
// Every use case takes the seller, or for a return's request the buyer, its caller authenticated:
// the shipment or return of another, of another marketplace, or of a suborder not paid for is
// ErrNotFound. A step that cannot be taken is refused (fulfillment.AsRefusal) and returned with
// what there is as it is.
type Fulfillment struct{ db *platform.DB }

// NewFulfillment returns the fulfillment of the marketplaces on db.
func NewFulfillment(db *platform.DB) *Fulfillment { return &Fulfillment{db} }

// Ship records that the seller sent its part of the order: the units, until now promised to it,
// leave the shelf. inventory.NothingToCommit when the shelf lacks some of them (a backorder not
// yet received): nothing ships.
func (f *Fulfillment) Ship(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID, t fulfillment.Tracking) (fulfillment.Shipment, error) {
	if t == (fulfillment.Tracking{}) {
		return fulfillment.Shipment{}, fmt.Errorf("app: ship: %w: no tracking", fulfillment.ErrBad)
	}
	return f.step(ctx, tenant, seller, suborder, func(p *sqlgen.Pipeline) error {
		fulfillment.In(p, tenant).Ship(seller, suborder, t)
		held := payments.HolderOf(tenant, suborder)
		if _, err := inventory.In(p, tenant).Commit(held, seller); err != nil {
			return err
		}
		orders.In(p, tenant).Record(orders.SuborderNamed(suborder), orders.Shipped)
		return nil
	})
}

// Deliver records that a shipped parcel arrived.
func (f *Fulfillment) Deliver(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID) (fulfillment.Shipment, error) {
	return f.step(ctx, tenant, seller, suborder, func(p *sqlgen.Pipeline) error {
		fulfillment.In(p, tenant).Deliver(seller, suborder)
		orders.In(p, tenant).Record(orders.SuborderNamed(suborder), orders.Delivered)
		return nil
	})
}

// Cancel gives up the seller's part of the order before it ships: its units are no longer promised
// to it, and the refund of what it cost is opened with the workflow that returns the money.
func (f *Fulfillment) Cancel(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID) (fulfillment.Shipment, error) {
	return f.cancel(ctx, tenant, seller, suborder, false)
}

// cancelOverdue is Cancel of a shipment whose time to ship is past, and of no other.
func (f *Fulfillment) cancelOverdue(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID) error {
	_, err := f.cancel(ctx, tenant, seller, suborder, true)
	return err
}

func (f *Fulfillment) cancel(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID, overdue bool) (fulfillment.Shipment, error) {
	return f.step(ctx, tenant, seller, suborder, func(p *sqlgen.Pipeline) error {
		// the payment before the stock, as in queueChange
		fulfillment.In(p, tenant).Cancel(seller, suborder, overdue)
		payments.In(p, tenant).OpenRefund(orders.SuborderNamed(suborder),
			"cancel:"+suborder.String())
		inventory.In(p, tenant).Release(payments.HolderOf(tenant, suborder), seller)
		orders.In(p, tenant).Record(orders.SuborderNamed(suborder), orders.SuborderCanceled)
		return nil
	})
}

// step makes one step of the seller's shipment, queued by queue behind the shipment's own update,
// and returns the shipment as it is then, in one round trip.
func (f *Fulfillment) step(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID,
	queue func(p *sqlgen.Pipeline) error) (fulfillment.Shipment, error) {
	if seller < 1 {
		return fulfillment.Shipment{}, ErrNotFound
	}
	var (
		tried *sqlgen.Try[*sqlgen.Pipeline]
		after fulfillment.Reading
	)
	err := f.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) (err error) {
		tried = p.Try(func(p *sqlgen.Pipeline) { err = queue(p) })
		after = fulfillment.In(p, tenant).Shipment(seller, suborder)
		return err
	})
	if err != nil {
		return fulfillment.Shipment{}, err
	}
	now, err := after.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return fulfillment.Shipment{}, ErrNotFound
	} else if err != nil {
		return fulfillment.Shipment{}, err
	}
	return now, tried.Err()
}

// RequestReturn records that the buyer sends back units of a shipped suborder, within its return
// window, to reach the seller within fulfillment.ReceiveWithin. key is the buyer's name for the
// request: a repeat of it is answered with the return it opened, as that stands by then, and opens
// no other. fulfillment.ErrKeyReused when the key asked for other lines of the suborder.
func (f *Fulfillment) RequestReturn(ctx context.Context, tenant platform.TenantID, buyer int64,
	suborder platform.PublicID, key orders.IdempotencyKey,
	lines fulfillment.ReturnLines) (fulfillment.Return, error) {
	if buyer < 1 {
		return fulfillment.Return{}, ErrNotFound
	}
	if key == (orders.IdempotencyKey{}) {
		return fulfillment.Return{}, fmt.Errorf("%w: a return without a key", fulfillment.ErrBad)
	}
	var (
		tried *sqlgen.Try[*sqlgen.Pipeline]
		under fulfillment.UnderReading
	)
	if err := f.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		tried = p.Try(func(p *sqlgen.Pipeline) {
			fulfillment.In(p, tenant).RequestReturn(buyer, suborder, key, lines)
			orders.In(p, tenant).Record(orders.SuborderNamed(suborder), orders.ReturnRequested)
		})
		under = fulfillment.In(p, tenant).ReturnUnder(buyer, suborder, key, lines)
		return nil
	}); err != nil {
		return fulfillment.Return{}, err
	}
	asked, err := under.Get()
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fulfillment.Return{}, ErrNotFound
	case err != nil:
		return fulfillment.Return{}, err
	case asked == fulfillment.Return{}:
		return asked, tried.Err()
	}
	return asked, nil // the return this opened or, the block refused, the one a repeat asks of
}

// ReceiveReturn records that the units of the seller's return arrived: those of the restocked
// listings go back on the shelf, and the refund of all of them is opened with the workflow that
// returns the money.
func (f *Fulfillment) ReceiveReturn(ctx context.Context, tenant platform.TenantID, seller int64,
	id platform.PublicID, restock fulfillment.Restock) (fulfillment.Return, error) {
	if seller < 1 {
		return fulfillment.Return{}, ErrNotFound
	}
	var (
		tried *sqlgen.Try[*sqlgen.Pipeline]
		after fulfillment.ReturnReading
	)
	if err := f.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) (err error) {
		reference := "return:" + id.String()
		tried = p.Try(func(p *sqlgen.Pipeline) {
			fulfillment.In(p, tenant).ReceiveReturn(seller, id, restock)
			// the payment before the stock, as in queueChange
			payments.In(p, tenant).OpenRefund(fulfillment.ReturnedValue(tenant, id), reference)
			err = inventory.In(p, tenant).Restock(fulfillment.Restocked(tenant, id), reference)
		})
		after = fulfillment.In(p, tenant).Return(seller, id)
		return err
	}); err != nil {
		return fulfillment.Return{}, err
	}
	now, err := after.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return fulfillment.Return{}, ErrNotFound
	} else if err != nil {
		return fulfillment.Return{}, err
	}
	return now, tried.Err()
}

// expire ends a return whose time is past, and no other.
func (f *Fulfillment) expire(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) error {
	return f.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		fulfillment.In(p, tenant).ExpireReturn(id)
		return nil
	})
}

// MaxSweepPage bounds the page of Sweep.
const MaxSweepPage = 1000

// Swept counts what a sweep did.
type Swept struct{ Canceled, Expired int }

// Sweep cancels every shipment of every marketplace that is past its time to ship, as Cancel does,
// and expires every return past its time to be received. control is the control plane's database
// (platform.RoleOperator), which is only read, page rows at a time (1 to MaxSweepPage): each one is
// changed in its own tenant's scope and within attempt, so that a row held elsewhere does not stop
// the sweep. One that was shipped, received or canceled meanwhile is left as it is, and one that
// fails is told to found and tried again by the next sweep. A sweep is of what was overdue when it
// reached it; it ends early with ctx or when control fails.
func (f *Fulfillment) Sweep(ctx context.Context, control *platform.DB, page int,
	attempt time.Duration, found func(Finding)) (swept Swept, err error) {
	if page < 1 || page > MaxSweepPage || attempt <= 0 {
		return swept, fmt.Errorf("app: sweep: a page of %d and an attempt of %v: want 1 to %d "+
			"and a positive duration", page, attempt, MaxSweepPage)
	}
	one := func(of Finding, done *int, step func(context.Context) error) error {
		bounded, cancel := context.WithTimeout(ctx, attempt)
		defer cancel()
		err := step(bounded)
		switch _, refused := fulfillment.AsRefusal(err); {
		case err == nil:
			*done++
		case refused: // the seller got there first
		case ctx.Err() != nil:
			return ctx.Err()
		default:
			of.Err = err
			found(of)
		}
		return nil
	}
	overdue := func(p *sqlgen.Pipeline,
		after *fulfillment.Overdue) *sqlgen.SliceFuture[fulfillment.Overdue] {
		return fulfillment.Across(p).Overdue(after, page)
	}
	if err := walk(ctx, control, page, pages(overdue, func(o fulfillment.Overdue) error {
		tenant := platform.TenantID(o.TenantID)
		return one(Finding{Tenant: tenant, Suborder: o.PublicID}, &swept.Canceled,
			func(ctx context.Context) error {
				return f.cancelOverdue(ctx, tenant, o.SellerID, o.PublicID)
			})
	})); err != nil {
		return swept, err
	}
	returns := func(p *sqlgen.Pipeline,
		after *fulfillment.OverdueReturn) *sqlgen.SliceFuture[fulfillment.OverdueReturn] {
		return fulfillment.Across(p).OverdueReturns(after, page)
	}
	err = walk(ctx, control, page, pages(returns, func(o fulfillment.OverdueReturn) error {
		tenant := platform.TenantID(o.TenantID)
		return one(Finding{Tenant: tenant, Return: o.PublicID}, &swept.Expired,
			func(ctx context.Context) error { return f.expire(ctx, tenant, o.PublicID) })
	}))
	return swept, err
}
