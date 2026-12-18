// Package fulfillment owns what becomes of a paid order: one shipment for each seller's part of it,
// which the seller ships or cancels, and which is canceled when it is not shipped in time; and the
// returns of shipped units.
//
//	shipment:  awaiting -> shipped -> delivered
//	               `-----> canceled
//	return:    requested -> received | expired
//
// Each step is one conditional update of the shipment's or the return's row (Ops), from the states
// that may take it: of any number of steps at once that one cannot all take, one is made and the
// others refused (NotAllowed). A suborder may be returned until its return window ends
// (ReturnWindow after its delivery); then its money is released to the seller, once (Ops.Release).
// A return and the release take turns on the shipment's row, and a released suborder is never
// returned. The module moves no stock and no money: what a step means for the order, its stock and
// its payment is the application's, in the transaction of the step.
package fulfillment

import (
	"embed"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment/internal/fulfillmentdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "fulfillment", FS: migrations, Dir: "migrations"}
}

// Status is the state of a shipment.
type Status string

// The states of a shipment.
const (
	// Awaiting: paid for, and the seller's to ship.
	Awaiting Status = "awaiting"
	// Shipped: the units have left the shelf.
	Shipped Status = "shipped"
	// Delivered: they arrived.
	Delivered Status = "delivered"
	// Canceled: they will not ship.
	Canceled Status = "canceled"
)

// successors is the table of transitions. A state is left once and never returned to.
var successors = map[Status][]Status{
	Awaiting: {Shipped, Canceled},
	Shipped:  {Delivered},
}

// CanBecome reports whether a shipment in the state may move to next.
func (s Status) CanBecome(next Status) bool { return slices.Contains(successors[s], next) }

// predecessors are the states that may be followed by next.
func predecessors(next Status) []string {
	var from []string
	for s := range successors {
		if s.CanBecome(next) {
			from = append(from, string(s))
		}
	}
	slices.Sort(from)
	return from
}

// The bounds of what a seller says of a parcel, in characters.
const (
	MaxCarrierLength  = 50
	MaxTrackingLength = 100
)

// ErrBad is the error of a value no step can be made of.
var ErrBad = errors.New("fulfillment: bad value")

// Tracking is what the seller says of the parcel: who carries it and the number to follow it by.
type Tracking struct{ carrier, number string }

// NewTracking validates what a seller says of a parcel.
func NewTracking(carrier, number string) (Tracking, error) {
	for _, v := range []struct {
		what, s string
		max     int
	}{{"carrier", carrier, MaxCarrierLength}, {"tracking number", number, MaxTrackingLength}} {
		if n := utf8.RuneCountInString(v.s); n < 1 || n > v.max || !utf8.ValidString(v.s) ||
			strings.ContainsRune(v.s, 0) {
			return Tracking{}, fmt.Errorf("%w: a %s of %q (1 to %d characters)", ErrBad, v.what,
				v.s, v.max)
		}
	}
	return Tracking{carrier, number}, nil
}

// Shipment is a seller's shipment as it stands.
type Shipment struct {
	Status Status
	ShipBy time.Time // when the sweep may cancel it
	// Carrier and Tracking are "" until it ships.
	Carrier, Tracking string
	// ReturnBy is when the time to ask for a return ends; zero until it ships.
	ReturnBy time.Time
	// Released says that the suborder's money is the seller's to be paid: nothing is returned.
	Released bool
}

// Reading is the future of a Shipment.
type Reading struct {
	row *sqlgen.RowFuture[fulfillmentdb.Row]
}

// Get returns the shipment: sql.ErrNoRows when the seller has none of that name.
func (r Reading) Get() (Shipment, error) {
	row, err := r.row.Get()
	if err != nil {
		return Shipment{}, err
	}
	s := Shipment{Status: Status(row.Status), ShipBy: row.ShipBy, Released: row.ReleasedAt != nil}
	if row.ReturnBy != nil {
		s.ReturnBy = *row.ReturnBy
	}
	if row.Carrier != nil && row.Tracking != nil {
		s.Carrier, s.Tracking = *row.Carrier, *row.Tracking
	}
	return s, nil
}

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *fulfillmentdb.Pipeline
	tenant int64
}

// In returns the fulfillment operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{fulfillmentdb.WrapPipeline(p), int64(tenant)}
}

const (
	labelOpen       = "fulfillment: a captured order's suborders get their shipments"
	labelStep       = "fulfillment: the shipment or return may take the step"
	labelReturnable = "fulfillment: the suborder may be returned now"
	labelNoneOpen   = "fulfillment: no return of the suborder is open"
	labelUnits      = "fulfillment: the suborder has the units to return"
	labelRestock    = "fulfillment: what is restocked is of the return"
)

// Refusal is a reason the module refused a step, as the use case reads it from the error of its
// pipeline (or of its Try block).
type Refusal int

// The refusals.
const (
	// NotAllowed: the shipment or return is not in a state that may take the step (it took another
	// first, its time is past, its money released, or it is not yet due), or there is none of that
	// name.
	NotAllowed Refusal = iota + 1
	// TooManyReturns: the suborder has had orders.MaxReturns returns.
	TooManyReturns
	// ReturnOpen: a return of the suborder is open; another may follow once it is received or has
	// expired. (Of a request under a key that opened a return, ReturnUnder answers that one.)
	ReturnOpen
	// NotReturnable: a line is not one of the suborder, or fewer of its units are left than asked.
	NotReturnable
	// BadRestock: a listing to restock is not a line of the return.
	BadRestock
)

// AsRefusal reports which refusal err is, when it is one.
func AsRefusal(err error) (Refusal, bool) {
	switch platform.AssertionLabel(err) {
	case labelStep, labelReturnable:
		return NotAllowed, true
	case labelNoneOpen:
		return ReturnOpen, true
	case labelUnits:
		return NotReturnable, true
	case labelRestock:
		return BadRestock, true
	}
	if platform.Constraint(err) == "shipments_returns_within_limit" {
		return TooManyReturns, true
	}
	return 0, false
}

// Open queues the shipments of the order that captured names (a query with the columns tenant_id
// and order_id: payments.CaptureOf), one for each of its suborders, to ship within ShipWithin of
// now. It fails the pipeline when there is none to open. An order's are opened once.
func (o Ops) Open(captured sqlgen.Query) {
	o.pl.Open(int64(ShipWithin/time.Second), captured,
		orders.Suborders()).AssertFound().Label(labelOpen)
}

// Ship queues the step of the seller's shipment of the suborder to Shipped.
func (o Ops) Ship(seller int64, suborder platform.PublicID, t Tracking) {
	o.step(Shipped, seller, suborder, &t.carrier, &t.number)
}

// Deliver queues the step to Delivered.
func (o Ops) Deliver(seller int64, suborder platform.PublicID) {
	o.step(Delivered, seller, suborder, nil, nil)
}

// Cancel queues the step to Canceled, and returns the suborder's id as CancelOverdue returns the
// ids of the suborders it canceled.
func (o Ops) Cancel(seller int64, suborder platform.PublicID) sqlgen.Arg[string] {
	return o.step(Canceled, seller, suborder, nil, nil).Arg()
}

func (o Ops) step(to Status, seller int64, suborder platform.PublicID,
	carrier, number *string) *sqlgen.RowFuture[string] {
	return o.pl.Step(fulfillmentdb.StepParams{Status: string(to), Carrier: carrier,
		Tracking: number, WindowSeconds: int64(ReturnWindow / time.Second),
		AssumedSeconds: int64(AssumedDelivered / time.Second),
		TenantID:       o.tenant, SellerID: seller, From: predecessors(to),
		Suborder: orders.SuborderNamed(suborder)}).AssertFound().Label(labelStep)
}

// Shipment reads the seller's shipment of the suborder.
func (o Ops) Shipment(seller int64, suborder platform.PublicID) Reading {
	return Reading{o.pl.ShipmentOf(orders.SuborderNamed(suborder), o.tenant, seller)}
}

// Control is the view of a control-plane pipeline (platform.DB.Control): the marketplaces a sweep
// visits. It changes nothing: what is overdue is changed in its marketplace's scope (Ops).
type Control struct{ pl *fulfillmentdb.Pipeline }

// Across returns that view on p. The pipeline fails unless its role sees every tenant's rows.
func Across(p *sqlgen.Pipeline) Control {
	platform.RequireEveryTenant(p)
	return Control{fulfillmentdb.WrapPipeline(p)}
}

// Overdue is a marketplace with a shipment awaiting, or a return requested, past its time at
// Before.
type Overdue = fulfillmentdb.Overdue

// Overdue reads at most limit marketplaces with something overdue, by id, after the one given
// (nil: the first page, which fixes the instant Before that a pass is of).
func (c Control) Overdue(after *Overdue, limit int) *sqlgen.SliceFuture[Overdue] {
	if after == nil {
		return c.pl.Overdue(nil, 0, int64(limit)) // tenant ids start at 1
	}
	return c.pl.Overdue(&after.Before, after.TenantID, int64(limit))
}

// Pick is what of a marketplace's shipments awaiting and returns requested past their time at
// Before (or now, by the database's clock, if that is earlier) a sweep takes in one pipeline: at
// most Limit of each, the longest overdue first, but for those another transaction holds, which a
// later sweep takes; of those named in Only, when it is not nil; and none named in Except.
type Pick struct {
	Before time.Time
	Limit  int
	Only   *Late
	Except Late
}

// Late names overdue shipments, by the ids of their suborders, and returns, by theirs.
type Late struct{ Suborders, Returns []int64 }

// Add names the shipment or return.
func (l *Late) Add(d Due) {
	if d.IsReturn {
		l.Returns = append(l.Returns, d.ID)
		return
	}
	l.Suborders = append(l.Suborders, d.ID)
}

// Due is an overdue shipment (of a suborder) or return, as Ops.Late reads it.
type Due = fulfillmentdb.Late

// WaitForLocks bounds each wait for a lock of the rest of the transaction to wait (at least a
// millisecond): past it, the statement that waits fails with SQLSTATE 55P03.
func (o Ops) WaitForLocks(wait time.Duration) {
	o.pl.WaitForLocks(max(wait.Milliseconds(), 1))
}

// CancelOverdue queues the cancellation of the shipments of the pick, and returns the ids of the
// suborders it canceled, as the text of a bigint[], for the statements that give back their
// money and their stock and record it (as Cancel's).
func (o Ops) CancelOverdue(p Pick) *sqlgen.RowFuture[string] {
	var only *string
	if p.Only != nil {
		only = new(array(p.Only.Suborders))
	}
	return o.pl.CancelOverdue(fulfillmentdb.CancelOverdueParams{Before: p.Before,
		OnlySuborders: only, ExceptSuborders: array(p.Except.Suborders), TenantID: o.tenant,
		Limit: int64(p.Limit)})
}

// ExpireOverdue queues the expiry of the returns of the pick, and returns how many it expired.
func (o Ops) ExpireOverdue(p Pick) *sqlgen.RowFuture[int64] {
	var only *string
	if p.Only != nil {
		only = new(array(p.Only.Returns))
	}
	return o.pl.ExpireOverdue(fulfillmentdb.ExpireOverdueParams{Before: p.Before,
		OnlyReturns: only, ExceptReturns: array(p.Except.Returns), TenantID: o.tenant,
		Limit: int64(p.Limit)})
}

// Late reads what the pick would take, as it stands, shipments first; Only aside. It skips what
// another transaction holds, as the pick does, by locking the rest (in a read-committed
// transaction).
func (o Ops) Late(p Pick) *sqlgen.SliceFuture[Due] {
	return o.pl.Late(fulfillmentdb.LateParams{Suborders: orders.Suborders(), TenantID: o.tenant,
		Before: p.Before, ExceptSuborders: array(p.Except.Suborders), Limit: int64(p.Limit),
		ExceptReturns: array(p.Except.Returns)})
}

// array is the text of a bigint[] of the ids.
func array(ids []int64) string {
	b := []byte{'{'}
	for i, id := range ids {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, id, 10)
	}
	return string(append(b, '}'))
}
