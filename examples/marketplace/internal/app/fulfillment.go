package app

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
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
// is canceled or expired (Sweep). Each is one transaction, one round trip (a sweep, one of each
// marketplace with anything overdue), and of any number of steps of one shipment or return that it
// cannot all take, one is made.
//
// Every use case takes the seller, or for a return's request the buyer, its caller authenticated:
// the shipment or return of another, of another marketplace, or of a suborder not paid for is
// ErrNotFound. A step that cannot be taken is refused (fulfillment.AsRefusal) and returned with
// what there is as it is.
type Fulfillment struct {
	db         *platform.DB
	sweepPages int           // MaxRunPages, which a test lowers
	lockWait   time.Duration // SweepLockWait, which a test changes
}

// NewFulfillment returns the fulfillment of the marketplaces on db.
func NewFulfillment(db *platform.DB) *Fulfillment {
	return &Fulfillment{db, MaxRunPages, SweepLockWait}
}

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
	return f.step(ctx, tenant, seller, suborder, func(p *sqlgen.Pipeline) error {
		queueCanceled(p, tenant, fulfillment.In(p, tenant).Cancel(seller, suborder))
		return nil
	})
}

// queueCanceled queues what the cancellation of shipments means, in its transaction: suborders is
// the text of a bigint[] of their suborders' ids. The refund of all that each cost is opened with
// the workflow that returns the money (the payment before the stock, as in queueChange), the units
// promised to its seller are given back, and its order's history records it.
func queueCanceled(p *sqlgen.Pipeline, tenant platform.TenantID, suborders sqlgen.Arg[string]) {
	payments.In(p, tenant).OpenRefunds(orders.Suborders(), suborders, "cancel")
	inventory.In(p, tenant).ReleaseHeld(payments.Holders(), suborders)
	orders.In(p, tenant).RecordEach(suborders, orders.SuborderCanceled)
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
		tried = p.Try(func(p *sqlgen.Pipeline) {
			fulfillment.In(p, tenant).ReceiveReturn(seller, id, restock)
			// the payment before the stock, as in queueChange
			payments.In(p, tenant).OpenRefund(fulfillment.ReturnedValue(tenant, id), "return")
			err = inventory.In(p, tenant).Restock(fulfillment.Restocked(tenant, id),
				"return:"+id.String())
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

const (
	// MaxSweepPage bounds the page of Sweep.
	MaxSweepPage = 1000
	// SweepLockWait bounds a sweep's wait for a lock on a payment, stock or order that what it
	// takes touches, at each of Write's attempts: past it, the shipment or return waits for the
	// next sweep (ErrHeld).
	SweepLockWait = 200 * time.Millisecond
	// maxLeftOut bounds the rows a sweep of a marketplace leaves out, refused or held: past it,
	// what fails is not a row but the marketplace's sweep (ErrNotSwept).
	maxLeftOut = 64
)

// Swept counts what a sweep did.
type Swept struct{ Canceled, Expired int }

func (s *Swept) add(t Swept) { s.Canceled, s.Expired = s.Canceled+t.Canceled, s.Expired+t.Expired }

var (
	// ErrNotSwept is the error of a finding of a marketplace whose sweep failed: what is overdue
	// there waits for the next sweep.
	ErrNotSwept = errors.New("app: the sweep of a marketplace failed")
	// ErrHeld is the error of a finding of a shipment or return a sweep left to the next for
	// another transaction (a lock held past SweepLockWait, or a deadlock its retries met again).
	ErrHeld = errors.New("app: held by another transaction")
)

// Sweep cancels every shipment of every marketplace that is past its time to ship, as Cancel does,
// and expires every return past its time to be received. control is the control plane's database
// (platform.RoleOperator), which is only read: a round trip lists page (1 to MaxSweepPage)
// marketplaces with anything overdue at a time. Each of them is swept in its own scope, as the
// application, a pipeline of at most page shipments and page returns at a time (one round trip,
// within attempt), until one takes less than a page. What another transaction holds is left to the
// next sweep, and what was shipped, received or canceled meanwhile as it is.
//
// A page the database refuses (a row that breaks an invariant: a bug, or a hand edit), or that
// meets another transaction (at each attempt it waits longer than SweepLockWait for a lock on what
// a row touches, or deadlocks), is read and run in halves, and halves of the halves that
// fail, a round trip each, until each is done or is one row, which is left out of the rest of the
// sweep and told to found: with the database's error, at every sweep until a person mends it, or
// with ErrHeld, until the next sweep takes it. A marketplace whose sweep fails otherwise, leaves
// out more than 64 rows or makes MaxRunPages pages is told to found (ErrNotSwept), and the sweep
// goes on with the next. One whose failed page has no row left (another sweep took them) is done
// until the next sweep.
// A sweep is of what was overdue when it began; it ends early with ctx or when control fails.
func (f *Fulfillment) Sweep(ctx context.Context, control *platform.DB, page int,
	attempt time.Duration, found func(Finding)) (swept Swept, err error) {
	if page < 1 || page > MaxSweepPage || attempt <= 0 {
		return swept, fmt.Errorf("app: sweep: a page of %d and an attempt of %v: want 1 to %d "+
			"and a positive duration", page, attempt, MaxSweepPage)
	}
	overdue := pages(func(p *sqlgen.Pipeline,
		after *fulfillment.Overdue) *sqlgen.SliceFuture[fulfillment.Overdue] {
		return fulfillment.Across(p).Overdue(after, page)
	}, func(o fulfillment.Overdue) error {
		tenant := platform.TenantID(o.TenantID)
		pick := fulfillment.Pick{Before: o.Before, Limit: page}
		done, err := f.sweepIn(ctx, tenant, pick, attempt, found)
		swept.add(done)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			found(Finding{Tenant: tenant, Err: fmt.Errorf("%w (tenant %d): %w", ErrNotSwept,
				tenant, err)})
		}
		return nil
	})
	return swept, walk(ctx, control, page, overdue)
}

// sweepIn sweeps the marketplace: a page at a time until one takes less, but for a page the
// database refused, which isolate takes apart.
func (f *Fulfillment) sweepIn(ctx context.Context, tenant platform.TenantID,
	pick fulfillment.Pick, attempt time.Duration, found func(Finding)) (swept Swept, err error) {
	for range f.sweepPages {
		done, err := f.sweepPage(ctx, tenant, pick, attempt)
		refused := isolable(err)
		if refused {
			done, err = f.isolate(ctx, tenant, &pick, attempt, found, err)
		}
		swept.add(done)
		if errors.Is(err, errGone) {
			return swept, nil
		}
		if err != nil || !refused && done.Canceled < pick.Limit && done.Expired < pick.Limit {
			return swept, err
		}
	}
	return swept, fmt.Errorf("%w: %d of %d", ErrRunCapped, f.sweepPages, pick.Limit)
}

// sweepPage is one pipeline of the pick, within attempt.
func (f *Fulfillment) sweepPage(ctx context.Context, tenant platform.TenantID,
	pick fulfillment.Pick, attempt time.Duration) (Swept, error) {
	ctx, cancel := context.WithTimeout(ctx, attempt)
	defer cancel()
	var (
		canceled *sqlgen.RowFuture[string]
		expired  *sqlgen.RowFuture[int64]
	)
	if err := f.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		ful := fulfillment.In(p, tenant)
		ful.WaitForLocks(f.lockWait)
		canceled = ful.CancelOverdue(pick)
		queueCanceled(p, tenant, canceled.Arg())
		expired = ful.ExpireOverdue(pick)
		return nil
	}); err != nil {
		return Swept{}, err
	}
	var err error
	suborders, n := platform.Get(&err, canceled), platform.Get(&err, expired)
	return Swept{Canceled: cardinality(suborders), Expired: int(n)}, err
}

// isolate is the error path of a page that failed for a row (isolable): it reads what the page
// would take and runs it in halves (split). Each row that fails alone is left out of the pick from
// then on. A page with no row left is errGone; one in which no row is done or fails alone did not
// fail for a row: its error (failed).
func (f *Fulfillment) isolate(ctx context.Context, tenant platform.TenantID,
	pick *fulfillment.Pick, attempt time.Duration, found func(Finding), failed error) (Swept,
	error) {
	read, cancel := context.WithTimeout(ctx, attempt)
	defer cancel()
	var due *sqlgen.SliceFuture[fulfillment.Due]
	if err := f.db.Write(read, tenant, func(p *sqlgen.Pipeline) error { // Late locks
		due = fulfillment.In(p, tenant).Late(*pick)
		return nil
	}); err != nil {
		return Swept{}, err
	}
	late, err := due.Get()
	if err != nil || len(late) == 0 {
		return Swept{}, cmp.Or(err, errGone)
	}
	left := leftOut(pick)
	swept, err := f.split(ctx, tenant, pick, late, attempt, found)
	if err == nil && swept == (Swept{}) && leftOut(pick) == left {
		err = fmt.Errorf("app: a page failed, and none of its %d rows alone: %w", len(late),
			failed)
	}
	return swept, err
}

// errGone is the error of isolate when nothing of what failed is left (overdue, and not held): a
// sweep beside this one took it.
var errGone = errors.New("app: what failed is gone")

// leftOut is the number of rows the pick leaves out.
func leftOut(pick *fulfillment.Pick) int {
	return len(pick.Except.Suborders) + len(pick.Except.Returns)
}

// split runs each half of late (of a page that failed) as a pick of its own, and splits again a
// half that fails for a row, down to one row, which is left out of the pick and told to found.
func (f *Fulfillment) split(ctx context.Context, tenant platform.TenantID,
	pick *fulfillment.Pick, late []fulfillment.Due, attempt time.Duration,
	found func(Finding)) (swept Swept, err error) {
	for _, half := range [][]fulfillment.Due{late[:len(late)/2], late[len(late)/2:]} {
		if len(half) == 0 {
			continue
		}
		only := *pick
		only.Only = &fulfillment.Late{}
		for _, d := range half {
			only.Only.Add(d)
		}
		done, err := f.sweepPage(ctx, tenant, only, attempt)
		switch {
		case err == nil:
		case !isolable(err):
			return swept, err
		case len(half) == 1 && leftOut(pick) == maxLeftOut:
			return swept, fmt.Errorf("app: %d rows left out, and another: %w", maxLeftOut, err)
		case len(half) == 1:
			pick.Except.Add(half[0])
			about := Finding{Tenant: tenant, Suborder: half[0].PublicID, Err: err}
			if half[0].IsReturn {
				about.Suborder, about.Return = platform.PublicID{}, half[0].PublicID
			}
			if held(err) {
				about.Err = fmt.Errorf("%w: %w", ErrHeld, err)
			}
			found(about)
			err = nil
		default:
			done, err = f.split(ctx, tenant, pick, half, attempt, found)
		}
		swept.add(done)
		if err != nil {
			return swept, err
		}
	}
	return swept, nil
}

// isolable reports that a pipeline of a sweep failed for a row of it: the database refused it for
// what it holds (a check of the application's, a constraint, a value out of range), or it met
// another transaction (held); not that it could not run.
func isolable(err error) bool {
	state := platform.SQLState(err)
	return platform.AssertionLabel(err) != "" || held(err) ||
		strings.HasPrefix(state, "22") || strings.HasPrefix(state, "23")
}

// held reports that a pipeline met another transaction: a lock waited for past lock_timeout
// (WaitForLocks), or a deadlock, at every attempt of Write.
func held(err error) bool {
	switch platform.SQLState(err) {
	case "55P03", "40P01":
		return true
	}
	return false
}

// cardinality is the number of elements of the text of a one-dimensional array.
func cardinality(array string) int {
	if array == "{}" {
		return 0
	}
	return strings.Count(array, ",") + 1
}
