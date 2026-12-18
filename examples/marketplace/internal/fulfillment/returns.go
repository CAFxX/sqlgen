package fulfillment

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment/internal/fulfillmentdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// ReturnStatus is the state of a return: requested until the seller receives its units or the time
// for that runs out.
type ReturnStatus string

// The states of a return.
const (
	ReturnRequested ReturnStatus = "requested"
	ReturnReceived  ReturnStatus = "received"
	ReturnExpired   ReturnStatus = "expired"
)

// Return is a return as it stands.
type Return struct {
	ID        platform.PublicID
	Status    ReturnStatus
	ReceiveBy time.Time // when the sweep may expire it
}

// ReturnLine is a number of units of one line of the order, named by its listing.
type ReturnLine struct {
	Listing  int64
	Quantity int32
}

// ReturnLines are the lines of a return: 1 to orders.MaxCartLines of them, each listing once.
type ReturnLines struct{ lines []fulfillmentdb.AskedLine }

// NewReturnLines validates what a buyer asks to send back.
func NewReturnLines(lines ...ReturnLine) (ReturnLines, error) {
	if len(lines) < 1 || len(lines) > orders.MaxCartLines {
		return ReturnLines{}, fmt.Errorf("%w: a return of %d lines (1 to %d)", ErrBad, len(lines),
			orders.MaxCartLines)
	}
	asked := make([]fulfillmentdb.AskedLine, len(lines))
	seen := make(map[int64]bool, len(lines))
	for i, l := range lines {
		if l.Listing < 1 || l.Quantity < 1 || l.Quantity > orders.MaxLineQuantity ||
			seen[l.Listing] {
			return ReturnLines{}, fmt.Errorf("%w: a returned line %+v (a listing once, 1 to %d "+
				"units)", ErrBad, l, orders.MaxLineQuantity)
		}
		seen[l.Listing] = true
		asked[i] = fulfillmentdb.AskedLine{ListingID: l.Listing, Quantity: l.Quantity}
	}
	return ReturnLines{asked}, nil
}

// Restock is which lines of a return the seller puts back on the shelf, by listing; the others are
// discarded. The zero value restocks nothing.
type Restock struct{ listings []int64 }

// NewRestock validates the listings the seller restocks: each once, at most orders.MaxCartLines.
func NewRestock(listings ...int64) (Restock, error) {
	if len(listings) > orders.MaxCartLines {
		return Restock{}, fmt.Errorf("%w: restock of %d listings (at most %d)", ErrBad,
			len(listings), orders.MaxCartLines)
	}
	sorted := slices.Clone(listings)
	slices.Sort(sorted)
	if len(sorted) > 0 && sorted[0] < 1 ||
		len(slices.Compact(slices.Clone(sorted))) != len(listings) {
		return Restock{}, fmt.Errorf("%w: restock of the listings %v (positive, each once)",
			ErrBad, listings)
	}
	return Restock{sorted}, nil
}

// ErrKeyReused is the error of a request under a key that opened a return of other lines of the
// suborder.
var ErrKeyReused = errors.New("fulfillment: the idempotency key asked for another return")

// RequestReturn queues the buyer's return of lines of the suborder under the key, to reach the
// seller within ReceiveWithin of now. It fails the pipeline when the buyer's suborder may not be
// returned now (NotAllowed), has had orders.MaxReturns returns (TooManyReturns), has one open or
// one under the key (ReturnOpen), and when a line is not one of the suborder or has fewer units
// left (NotReturnable). Whether the failure is of a repeat is what ReturnUnder reads. It needs
// READ COMMITTED: each statement must see what the one whose row lock it waited for committed.
func (o Ops) RequestReturn(buyer int64, suborder platform.PublicID, key orders.IdempotencyKey,
	l ReturnLines) {
	named := orders.SuborderNamed(suborder)
	o.pl.LockReturnable(named, o.tenant, orders.OfBuyer(platform.TenantID(o.tenant), buyer)).
		AssertFound().Label(labelReturnable)
	o.pl.OpenReturn(int64(ReceiveWithin/time.Second), named, key.String(), o.tenant).
		AssertFound().Label(labelNoneOpen)
	o.pl.ReturnLines(named, l.lines, orders.Lines(), o.tenant).
		AssertRows(int64(len(l.lines))).Label(labelUnits)
}

// ReceiveReturn queues the seller's receipt of a requested return of its suborder, with what it
// restocks. It fails the pipeline when the seller has no such return requested (NotAllowed), and
// when a restocked listing is not a line of it (BadRestock). What the receipt means for the money
// and the shelf is the application's (ReturnedValue, Restocked).
func (o Ops) ReceiveReturn(seller int64, id platform.PublicID, r Restock) {
	o.pl.ReceiveReturn(o.tenant, id, seller).AssertRows(1).Label(labelStep)
	o.pl.MarkRestock(platform.IDArray(r.listings), o.tenant, id).
		AssertFound().Label(labelRestock)
}

// UnderReading is the future of the return of a buyer's suborder asked for under a key.
type UnderReading struct {
	row *sqlgen.RowFuture[fulfillmentdb.UnderRow]
}

// Get returns the return, the zero Return when nothing was asked under the key: sql.ErrNoRows when
// the buyer has no shipment of that name, ErrKeyReused when the return is of other lines.
func (r UnderReading) Get() (Return, error) {
	row, err := r.row.Get()
	switch {
	case err != nil || row.PublicID == nil || row.Status == nil || row.ReceiveBy == nil:
		return Return{}, err
	case !row.Same:
		return Return{}, ErrKeyReused
	}
	return Return{ID: *row.PublicID, Status: ReturnStatus(*row.Status),
		ReceiveBy: *row.ReceiveBy}, nil
}

// ReturnUnder reads the return of the buyer's suborder asked for under the key, with these lines.
func (o Ops) ReturnUnder(buyer int64, suborder platform.PublicID, key orders.IdempotencyKey,
	l ReturnLines) UnderReading {
	return UnderReading{o.pl.ReturnUnder(l.lines, orders.SuborderNamed(suborder), key.String(),
		o.tenant, orders.OfBuyer(platform.TenantID(o.tenant), buyer))}
}

// ReturnReading is the future of a Return.
type ReturnReading struct {
	row *sqlgen.RowFuture[fulfillmentdb.ReturnRow]
}

// Get returns the return: sql.ErrNoRows when the seller has none of that name.
func (r ReturnReading) Get() (Return, error) {
	row, err := r.row.Get()
	if err != nil {
		return Return{}, err
	}
	return Return{ID: row.PublicID, Status: ReturnStatus(row.Status),
		ReceiveBy: row.ReceiveBy}, nil
}

// Return reads the seller's return.
func (o Ops) Return(seller int64, id platform.PublicID) ReturnReading {
	return ReturnReading{o.pl.ReturnOf(o.tenant, id, seller)}
}

// Releases is what of the marketplace's suborders a page of a payout run releases: at most Limit
// whose return window had ended at Before (nil: now) and that have no return open and are not held
// for their money, the longest due first, but for those another transaction holds, which a later
// run takes; of those named in Only, when it is not nil; and none named in Except (by the ids of
// the suborders).
type Releases struct {
	Before *time.Time
	Limit  int
	Only   *[]int64
	Except []int64
}

// Release queues the release of what r takes (held, a query with columns tenant_id and
// suborder_id: payments.HeldSuborders, says what is held), and returns which suborders it
// released, for the statement that posts their money (ledger.Ops.PostReleases). A released suborder
// is never returned again. It needs READ COMMITTED.
func (o Ops) Release(r Releases, held sqlgen.Query) sqlgen.Arg[string] {
	return o.pl.Release(o.tenant, o.LockReleasable(r, held), held).Arg()
}

// LockReleasable locks what r takes, as Release does, and returns which suborders those are (as
// the text of a bigint[]), but releases nothing: for a payout run that reads what a page that
// failed would take (Releasing).
func (o Ops) LockReleasable(r Releases, held sqlgen.Query) sqlgen.Arg[string] {
	var only *string
	if r.Only != nil {
		only = new(platform.IDArray(*r.Only))
	}
	return o.pl.LockReleasable(fulfillmentdb.LockReleasableParams{TenantID: o.tenant,
		Before: r.Before, Held: held, Limit: int64(r.Limit), OnlySuborders: only,
		ExceptSuborders: platform.IDArray(r.Except)}).Arg()
}

// Releasing is a shipment whose money a payout run would release: of its suborder, by id and
// public id, and its seller.
type Releasing = fulfillmentdb.Releasing

// Releasing reads the shipments of the suborders locked names (as LockReleasable says them), by
// their suborders' ids.
func (o Ops) Releasing(locked sqlgen.Arg[string]) *sqlgen.SliceFuture[Releasing] {
	return o.pl.Releasing(orders.Suborders(), o.tenant, locked)
}
