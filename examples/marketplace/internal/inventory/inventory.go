// Package inventory owns how many units of a variant a seller can promise: the stock of each
// (variant, seller) at the seller's one fulfillment location, the ledger of every change of it, and
// the reservations that hold units for a cart or an order until they ship, are given back or
// expire. A reservation begins as a hold, which expires; confirmed (an order that is being paid),
// it does not, and its units stay promised until they ship or are given back.
//
// The ledger (stock_movements) is the source of truth and is append-only; the balance on each stock
// item (on_hand, reserved) is what the availability checks read. Every operation that changes the
// stock is one statement that writes the movement, the change to the balance and, for a
// reservation, its row, so that they cannot part (Reconcile and the ledger replay test prove the
// two agree); the constraints of the tables are what the database guarantees whoever writes, and
// a writer that bypasses the module's statements is not guaranteed to keep the balance equal to
// the ledger. Units may be promised beyond the shelf up to the item's backorder limit (a
// backorder); they cannot ship before they are received. A hold lasts for a time from when it is
// made, by the database's clock, and once it has run out it promises nothing: Reserve ends the
// ones on its items first, ExpireDue sweeps the rest, and Confirm and Commit take only a hold that
// has not expired.
//
// The operations that must succeed assert what they expect (their statements are guarded writes),
// which fails the pipeline of the use case and rolls everything back; AsRefusal says which rule
// refused.
package inventory

import (
	"embed"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory/internal/inventorydb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "inventory", FS: migrations, Dir: "migrations"}
}

type (
	Reservation    = inventorydb.Reservation
	Movement       = inventorydb.Movement
	Reconciliation = inventorydb.Reconciliation
	Stock          = inventorydb.Stock
	Settled        = inventorydb.Settled
)

// The bounds of the module.
const (
	// MaxLines bounds the lines of one receipt or reservation.
	MaxLines = 200
	// MaxQuantity bounds the quantity of one line.
	MaxQuantity = 1_000_000_000
	// MaxHeldItems bounds the items a holder holds at a time (what Release and Commit read):
	// Reserve enforces it.
	MaxHeldItems = MaxLines
	// MaxLazyExpiry bounds the due holds that a Reserve ends on its items before it promises.
	MaxLazyExpiry = 1000
	// MaxHolderLength bounds a holder's name, in characters.
	MaxHolderLength = 100
	// MaxReservationLife is the longest a reservation can be held (whole seconds count).
	MaxReservationLife = 30 * 24 * time.Hour
	// MaxPage bounds a page of a list: a limit is clamped to 1..MaxPage.
	MaxPage = 200
	// MaxBackorderLimit bounds how far past the shelf units may be promised.
	MaxBackorderLimit = 1_000_000_000_000
)

// ErrBad is the error of a value no operation can be made of.
var ErrBad = errors.New("inventory: bad value")

func bad(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBad, fmt.Sprintf(format, args...))
}

// Line is a quantity of a variant of a seller (which has one fulfillment location).
type Line struct {
	Variant  int64
	Seller   int64
	Quantity int64
}

// Lines are valid lines: between 1 and MaxLines, positive ids, a quantity from 1 to MaxQuantity,
// each (variant, seller) once (a repeated one is merged into the first), in a canonical order.
type Lines struct{ lines []Line }

// NewLines validates and merges lines.
func NewLines(lines ...Line) (Lines, error) {
	if len(lines) < 1 || len(lines) > MaxLines {
		return Lines{}, bad("%d lines (1 to %d allowed)", len(lines), MaxLines)
	}
	merged := make([]Line, 0, len(lines))
	for _, l := range lines {
		if l.Variant < 1 || l.Seller < 1 || l.Quantity < 1 || l.Quantity > MaxQuantity {
			return Lines{}, bad("line %+v (ids are positive, quantity 1 to %d)", l, MaxQuantity)
		}
		i := slices.IndexFunc(merged, func(m Line) bool {
			return m.Variant == l.Variant && m.Seller == l.Seller
		})
		if i < 0 {
			merged = append(merged, l)
			continue
		}
		if merged[i].Quantity += l.Quantity; merged[i].Quantity > MaxQuantity {
			return Lines{}, bad("variant %d of seller %d: more than %d in all", l.Variant, l.Seller,
				MaxQuantity)
		}
	}
	slices.SortFunc(merged, func(a, b Line) int {
		if a.Variant != b.Variant {
			return int(a.Variant - b.Variant)
		}
		return int(a.Seller - b.Seller)
	})
	return Lines{merged}, nil
}

// All returns the lines, in a canonical order.
func (l Lines) All() []Line { return slices.Clone(l.lines) }

// Given is the lines as a query of the columns Reserve reads (variant_id, seller_id, quantity).
func Given(lines Lines) sqlgen.Query {
	in := make([]inventorydb.GivenLine, len(lines.lines))
	for i, l := range lines.lines {
		in[i] = inventorydb.GivenLine{VariantID: l.Variant, SellerID: l.Seller,
			Quantity: l.Quantity}
	}
	return inventorydb.GivenQuery(in)
}

// Holder names who a reservation is held for (a cart, an order): the reservations of one holder are
// given back or shipped together, and a holder holds a stock item once.
type Holder string

// NewHolder validates a holder: 1 to MaxHolderLength characters.
func NewHolder(s string) (Holder, error) {
	if n := utf8.RuneCountInString(s); n < 1 || n > MaxHolderLength {
		return "", bad("a holder of %d characters", n)
	}
	return Holder(s), nil
}

// Query is the holder as the query Release reads (a column holder, one row).
func (h Holder) Query() sqlgen.Query { return inventorydb.NamedQuery(string(h)) }

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *inventorydb.Pipeline
	tenant int64
}

// In returns the inventory operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{inventorydb.WrapPipeline(p), int64(tenant)}
}

const (
	labelReserve = "inventory: reserve"
	labelCommit  = "inventory: commit"
	labelConfirm = "inventory: confirm"
	labelAdjust  = "inventory: adjust"
	labelBackord = "inventory: set backorder limit"
	labelHolder  = "inventory: holder room"
)

// RuleReadCommitted is the label of the assertion that fails every write of inventory that takes a
// lock first (Receive, Adjust, Reserve, Release, Confirm, Commit, ExpireDue) in a transaction that
// is not READ COMMITTED (platform.AssertionLabel recognises it): the statements after the lock
// read what the writer they waited for committed (the shelf, the promise, the holder's holds),
// which only a per-statement snapshot lets them see.
const RuleReadCommitted = "inventory rules run read committed"

// Refusal is a reason inventory refused a step, as the use case reads it from the error of its
// pipeline (the whole pipeline is rolled back).
type Refusal int

const (
	// OutOfStock: a line of the reservation has no stock item, or no room for it.
	OutOfStock Refusal = iota + 1
	// AlreadyHeld: the holder already holds one of the items.
	AlreadyHeld
	// NothingToCommit: the holder has nothing of the seller's to ship, a hold among it ran out, or
	// the shelf lacks units for one.
	NothingToCommit
	// AdjustRefused: no such stock item, or the shelf would go below zero or below what is
	// promised (plus the backorder limit).
	AdjustRefused
	// BackorderRefused: no such stock item, or more is promised than the new limit allows.
	BackorderRefused
	// DuplicateReference: a receipt or an adjustment of the item with this reference was made
	// already (a retry, or a reference used twice).
	DuplicateReference
	// HolderAtItsLimit: the holder would hold more than MaxHeldItems items.
	HolderAtItsLimit
	// NothingToConfirm: the holder does not have the holds to confirm (they ran out, or were ended
	// or confirmed already).
	NothingToConfirm
)

// AsRefusal reports which refusal err is, when it is one.
func AsRefusal(err error) (Refusal, bool) {
	switch platform.AssertionLabel(err) {
	case labelReserve:
		return OutOfStock, true
	case labelCommit:
		return NothingToCommit, true
	case labelConfirm:
		return NothingToConfirm, true
	case labelAdjust:
		return AdjustRefused, true
	case labelBackord:
		return BackorderRefused, true
	case labelHolder:
		return HolderAtItsLimit, true
	}
	switch platform.Constraint(err) {
	case "reservations_holds_an_item_once":
		return AlreadyHeld, true
	case "stock_movements_reference_once":
		return DuplicateReference, true
	}
	return 0, false
}

// MaxReferenceLength bounds the reference of a receipt or an adjustment, in characters.
const MaxReferenceLength = 100

// checkReference refuses a reference that is missing (a receipt or an adjustment without one could
// be applied twice by a retry) or too long.
func checkReference(reference string) error {
	if reference == "" {
		return bad("a receipt or an adjustment without a reference")
	}
	if n := utf8.RuneCountInString(reference); n > MaxReferenceLength {
		return bad("a reference of %d characters (at most %d)", n, MaxReferenceLength)
	}
	return nil
}

// Receive puts units on the shelf (creating the stock item the first time): one receipt movement
// per line, with the reference (a delivery note, a purchase order: required), which the database
// accepts once per item (DuplicateReference): a retried delivery is refused, not counted twice.
func (o Ops) Receive(lines Lines, reference string) (*sqlgen.ExecFuture, error) {
	if err := checkReference(reference); err != nil {
		return nil, err
	}
	in := make([]inventorydb.ReceiptLine, len(lines.lines))
	for i, l := range lines.lines {
		in[i] = inventorydb.ReceiptLine{VariantID: l.Variant, SellerID: l.Seller,
			Quantity: l.Quantity}
	}
	o.requireReadCommitted()
	o.pl.EnsureItems(o.tenant, in)
	return o.receive(Given(lines), reference).AssertRows(int64(len(in))), nil
}

// Restock puts units that came back on the shelves of the items they left: lines is a query with
// the columns variant_id, seller_id and quantity, each item once and at most MaxLines of them
// (fulfillment.Restocked), possibly none. As with Receive, the reference is accepted once per item.
func (o Ops) Restock(lines sqlgen.Query, reference string) error {
	if err := checkReference(reference); err != nil {
		return err
	}
	o.requireReadCommitted()
	o.receive(lines, reference)
	return nil
}

// receive queues the receipt of the lines into stock items that exist.
func (o Ops) receive(lines sqlgen.Query, reference string) *sqlgen.ExecFuture {
	o.pl.LockItems(o.tenant, lines, MaxLines)
	return o.pl.Receive(o.tenant, reference, lines)
}

// Adjust corrects the shelf by delta (not zero, at most MaxQuantity either way: a count found more
// or fewer): AdjustRefused if that would take it below zero or below what is promised (plus the
// backorder limit), or there is no such stock item; DuplicateReference if the item had a receipt or
// an adjustment with the same reference (required: a count is told once). It returns the id of
// the movement.
func (o Ops) Adjust(variant, seller, delta int64,
	reference string) (*sqlgen.RowFuture[int64], error) {
	if delta == 0 || delta < -MaxQuantity || delta > MaxQuantity {
		return nil, bad("an adjustment of %d", delta)
	}
	if err := checkReference(reference); err != nil {
		return nil, err
	}
	o.requireReadCommitted()
	item := Given(Lines{[]Line{{Variant: variant, Seller: seller, Quantity: 1}}})
	o.pl.LockItems(o.tenant, item, 1)
	return o.pl.Adjust(o.tenant, variant, seller, delta, reference).AssertFound().Label(
		labelAdjust), nil
}

// SetBackorderLimit sets how many units beyond the shelf may be promised (0: none, at most
// MaxBackorderLimit): BackorderRefused if more is promised than that, or there is no such stock
// item.
func (o Ops) SetBackorderLimit(variant, seller, limit int64) (*sqlgen.RowFuture[int64], error) {
	if limit < 0 || limit > MaxBackorderLimit {
		return nil, bad("a backorder limit of %d", limit)
	}
	return o.pl.SetBackorderLimit(limit, o.tenant, variant, seller).AssertFound().Label(
		labelBackord), nil
}

// Reserve promises the lines to the holder for life (from when its statement runs, by the
// database's clock: at least a second, at most MaxReservationLife), all of them or none: OutOfStock
// if any line has no room (the shelf plus the backorder limit, minus what is promised), AlreadyHeld
// if the holder holds the item already, HolderAtItsLimit if the holder would hold more than
// MaxHeldItems items. lines is a query of the columns variant_id, seller_id and quantity (bigint),
// each (variant, seller) once and each quantity from 1 to MaxQuantity: Given makes it of Lines, and
// a module composes its own (orders: the demand of a cart), of which at most MaxHeldItems are read
// (more is HolderAtItsLimit). The holds on these items that have run out of time (at most
// MaxLazyExpiry of the earliest) end first, in the same transaction: they promise nothing. Of any
// number of concurrent reservations of the last unit exactly one wins. It returns the number of
// lines reserved.
func (o Ops) Reserve(holder Holder, life time.Duration,
	lines sqlgen.Query) (*sqlgen.RowFuture[int64], error) {
	if life < time.Second || life > MaxReservationLife {
		return nil, bad("a hold for %v (a second to %v)", life, MaxReservationLife)
	}
	o.requireReadCommitted()
	o.pl.LockHolder(string(holder), o.tenant)
	o.pl.LockItems(o.tenant, lines, MaxHeldItems+1)
	o.settle(inventorydb.PickDueOnItemsQuery(lines, MaxHeldItems+1, o.tenant, MaxLazyExpiry),
		"expired")
	o.pl.HolderRoom(o.tenant, string(holder), lines, MaxHeldItems).AssertFound().Label(labelHolder)
	return o.pl.Reserve(lines, MaxHeldItems+1, o.tenant, string(holder),
		int64(life/time.Second)).AssertFound().Label(labelReserve), nil
}

// EverySeller is the seller of a Release of all of a holder's reservations.
const EverySeller int64 = 0

// Release gives back the reservations, held or confirmed, of the holder that holder names (a query
// with a column holder, of one row: Holder.Query, or another module's contract), those of the
// seller's items only unless seller is EverySeller. Nothing is wrong if it has none (a release is
// idempotent). It returns the ids it released.
func (o Ops) Release(holder sqlgen.Query, seller int64) *sqlgen.SliceFuture[Settled] {
	o.requireReadCommitted()
	return o.settle(o.held(holder, seller), "released")
}

// ReleaseHeld is Release of a set of holders, each at one seller: held is a query with the columns
// tenant_id, key (bigint), holder and seller_id (another module's contract, which takes its tenant
// predicate from the statement), of which the rows of the keys are released; keys is the text of a
// bigint[], a value the pipeline may compute. It returns the ids it released.
func (o Ops) ReleaseHeld(held sqlgen.Query, keys sqlgen.Arg[string]) *sqlgen.SliceFuture[Settled] {
	o.requireReadCommitted()
	locked := o.pl.LockHeld(keys, held, o.tenant, MaxLines).Arg()
	return o.pl.Settle("released", o.tenant, locked)
}

// Confirm confirms the n holds (the lines of its order, a value the pipeline may compute) of the
// holder that holder names (as for Release): from then on they do not expire, and their units,
// those not received yet included, stay promised until they ship or are released. It is all or
// nothing (the pipeline, or the Try block around it, is rolled back otherwise): NothingToConfirm if
// the holder does not have exactly n holds that have not expired (by the database's clock), or n
// is not 1 to MaxLines.
func (o Ops) Confirm(holder sqlgen.Query, n sqlgen.Arg[int64]) *sqlgen.RowFuture[int64] {
	o.requireReadCommitted()
	picked := o.lock(o.held(holder, EverySeller))
	return o.pl.Confirm(o.tenant, picked, n, MaxLines).AssertFound().Label(labelConfirm)
}

// Commit ships what the holder that holder names (as for Release) holds of the seller's items: the
// units leave the shelf and the promise. It is all or nothing (the pipeline is rolled back
// otherwise): NothingToCommit if the holder holds nothing of the seller's, or any of it is a hold
// that has expired (by the database's clock; a confirmed reservation does not) or lacks units on
// the shelf (a backorder not yet received). It returns the ids it shipped.
func (o Ops) Commit(holder sqlgen.Query, seller int64) (*sqlgen.SliceFuture[Settled], error) {
	if seller < 1 {
		return nil, bad("a shipment of seller %d", seller)
	}
	o.requireReadCommitted()
	held := o.held(holder, seller)
	locked := o.lock(held)
	o.pl.Remaining(held, true).AssertFound().Label(labelCommit)
	shipped := o.pl.Settle("committed", o.tenant, locked)
	o.pl.Remaining(held, false).AssertFound().Label(labelCommit)
	return shipped, nil
}

// held is the open reservations of the holder at the seller (EverySeller: all of them).
func (o Ops) held(holder sqlgen.Query, seller int64) sqlgen.Query {
	return inventorydb.PickHolderQuery(seller, o.tenant, holder, MaxLines)
}

// ExpireDue gives back the holds that have expired (by the database's clock: a
// sweep cannot expire a hold early), the earliest first, at most limit of them, clamped to
// 1..MaxPage (a sweep runs it until it returns fewer), and returns the ids.
func (o Ops) ExpireDue(limit int) *sqlgen.SliceFuture[Settled] {
	o.requireReadCommitted()
	return o.settle(inventorydb.PickDueQuery(o.tenant, page(limit)), "expired")
}

// requireReadCommitted queues the check that comes before the first lock of a write.
func (o Ops) requireReadCommitted() {
	platform.RequireReadCommitted(o.pl.Runtime(), RuleReadCommitted)
}

// settle ends the picked reservations as outcome, after locking their stock items.
func (o Ops) settle(picked sqlgen.Query, outcome string) *sqlgen.SliceFuture[Settled] {
	return o.pl.Settle(outcome, o.tenant, o.lock(picked))
}

// lock locks the stock items of the picked reservations and forwards their ids: what a statement
// then changes is what was picked, on items this transaction holds, and no other.
func (o Ops) lock(picked sqlgen.Query) sqlgen.Arg[string] {
	return o.pl.LockPicked(picked, o.tenant).Arg()
}

// ReservationsOf lists the holder's reservations, in any status, by stock item.
func (o Ops) ReservationsOf(holder Holder) *sqlgen.SliceFuture[Reservation] {
	return o.pl.ReservationsOf(o.tenant, string(holder), MaxLines)
}

func page(limit int) int64 { return int64(min(max(limit, 1), MaxPage)) }

// Ledger lists up to limit movements of a stock item with ids after afterID, oldest first.
func (o Ops) Ledger(stockItem, afterID int64, limit int) *sqlgen.SliceFuture[Movement] {
	return o.pl.Ledger(o.tenant, stockItem, afterID, page(limit))
}

// Reconcile reads what the ledger and the reservations say of up to limit stock items with ids
// after afterID (see Consistent).
func (o Ops) Reconcile(afterID int64, limit int) *sqlgen.SliceFuture[Reconciliation] {
	return o.pl.Reconcile(o.tenant, afterID, page(limit))
}

// StockOf reads the stock of between 1 and MaxLines variants (positive ids), as Availability
// defines it. A variant with no stock item has no row.
func (o Ops) StockOf(variants []int64) (*sqlgen.SliceFuture[Stock], error) {
	if len(variants) < 1 || len(variants) > MaxLines {
		return nil, bad("%d variants (1 to %d allowed)", len(variants), MaxLines)
	}
	for _, v := range variants {
		if v < 1 {
			return nil, bad("variant %d", v)
		}
	}
	return o.pl.StockOf(Availability(platform.TenantID(o.tenant)), variants), nil
}
