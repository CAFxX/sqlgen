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

// Fulfillment is what becomes of paid orders: a seller ships, or cancels, its part of one, and what
// is not shipped in time is canceled (Sweep). Each is one transaction, one round trip, and of any
// number of steps of one shipment that it cannot all take, one is made.
//
// Every use case takes the seller its caller authenticated: the shipment of another seller, of
// another marketplace, or of a suborder not paid for is ErrNotFound. A step the shipment cannot
// take is refused (fulfillment.AsRefusal) and returned with the shipment as it is.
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
		orders.In(p, tenant).Record(suborder, orders.Shipped)
		return nil
	})
}

// Deliver records that a shipped parcel arrived.
func (f *Fulfillment) Deliver(ctx context.Context, tenant platform.TenantID, seller int64,
	suborder platform.PublicID) (fulfillment.Shipment, error) {
	return f.step(ctx, tenant, seller, suborder, func(p *sqlgen.Pipeline) error {
		fulfillment.In(p, tenant).Deliver(seller, suborder)
		orders.In(p, tenant).Record(suborder, orders.Delivered)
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
		payments.In(p, tenant).OpenRefund(suborder, "cancel:"+suborder.String())
		inventory.In(p, tenant).Release(payments.HolderOf(tenant, suborder), seller)
		orders.In(p, tenant).Record(suborder, orders.SuborderCanceled)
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

// MaxSweepPage bounds the page of Sweep.
const MaxSweepPage = 1000

// Sweep cancels every shipment of every marketplace that is past its time to ship, as Cancel does,
// and returns how many it canceled. control is the control plane's database
// (platform.RoleOperator), which is only read, page rows at a time (1 to MaxSweepPage): each
// shipment is canceled in its own tenant's scope and within attempt, so that a row held elsewhere
// does not stop the sweep. One that the seller shipped or canceled meanwhile is left as it is, and
// one that fails is told to found and tried again by the next sweep. A sweep is of what was overdue
// when it began; it ends early with ctx or when control fails.
func (f *Fulfillment) Sweep(ctx context.Context, control *platform.DB, page int,
	attempt time.Duration, found func(Finding)) (canceled int, err error) {
	if page < 1 || page > MaxSweepPage || attempt <= 0 {
		return 0, fmt.Errorf("app: sweep: a page of %d and an attempt of %v: want 1 to %d and a "+
			"positive duration", page, attempt, MaxSweepPage)
	}
	overdue := func(p *sqlgen.Pipeline,
		after *fulfillment.Overdue) *sqlgen.SliceFuture[fulfillment.Overdue] {
		return fulfillment.Across(p).Overdue(after, page)
	}
	err = walk(ctx, control, page, overdue, func(o fulfillment.Overdue) error {
		tenant := platform.TenantID(o.TenantID)
		bounded, cancel := context.WithTimeout(ctx, attempt)
		defer cancel()
		err := f.cancelOverdue(bounded, tenant, o.SellerID, o.PublicID)
		switch _, refused := fulfillment.AsRefusal(err); {
		case err == nil:
			canceled++
		case refused: // the seller got there first
		case ctx.Err() != nil:
			return ctx.Err()
		default:
			found(Finding{Tenant: tenant, Suborder: o.PublicID, Err: err})
		}
		return nil
	})
	return canceled, err
}
