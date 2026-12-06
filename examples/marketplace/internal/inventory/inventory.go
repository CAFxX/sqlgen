// Package inventory owns how many units of a variant a seller can promise: the stock of each
// (variant, seller) at the seller's one fulfillment location, the ledger of every change of it, and
// the reservations that hold units for a cart or an order until they ship, are given back or
// expire.
//
// The ledger (stock_movements) is the source of truth and is append-only; the balance on each stock
// item (on_hand, reserved) is what the availability checks read, and it is only ever written by a
// statement that writes the movement explaining the change in the same breath (Reconcile and the
// ledger replay test prove the two agree). Units may be promised beyond the shelf up to the
// item's backorder limit (a backorder); they cannot ship before they are received.
//
// Every operation is a conditional statement that changes nothing when its condition fails; the
// ones that must succeed assert their row count, which fails the pipeline of the use case and rolls
// everything back (see AsRefusal for what a failure means).
package inventory

import (
	"embed"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory/internal/inventorydb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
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
	// MaxHolderLength bounds a holder's name, in characters.
	MaxHolderLength = 100
	// MaxReservationLife is the longest a reservation can be held.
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

// Len is the number of distinct lines.
func (l Lines) Len() int { return len(l.lines) }

// All returns the lines, in a canonical order.
func (l Lines) All() []Line { return slices.Clone(l.lines) }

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

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *inventorydb.Pipeline
	tenant int64
}

// In returns the inventory operations on p for the tenant.
func In(p *runtime.Pipeline, tenant platform.TenantID) Ops {
	return Ops{inventorydb.WrapPipeline(p), int64(tenant)}
}

const (
	labelReserve = "inventory: reserve"
	labelCommit  = "inventory: commit"
	labelAdjust  = "inventory: adjust"
	labelBackord = "inventory: set backorder limit"
)

// Refusal is a reason inventory refused a step, as the use case reads it from the error of its
// pipeline (the whole pipeline is rolled back).
type Refusal int

const (
	// OutOfStock: a line of the reservation has no stock item, or no room for it.
	OutOfStock Refusal = iota + 1
	// AlreadyHeld: the holder already holds one of the items.
	AlreadyHeld
	// BadExpiry: the reservation would not expire in the future, or in 30 days.
	BadExpiry
	// NothingToCommit: the holder does not have the reservations to ship, or the shelf lacks units
	// for one.
	NothingToCommit
	// AdjustRefused: no such stock item, or the shelf would go below zero or below what is
	// promised (plus the backorder limit).
	AdjustRefused
	// BackorderRefused: no such stock item, or more is promised than the new limit allows.
	BackorderRefused
)

// AsRefusal reports which refusal err is, when it is one.
func AsRefusal(err error) (Refusal, bool) {
	var a *runtime.AssertionError
	if errors.As(err, &a) {
		switch a.Label {
		case labelReserve:
			return OutOfStock, true
		case labelCommit:
			return NothingToCommit, true
		case labelAdjust:
			return AdjustRefused, true
		case labelBackord:
			return BackorderRefused, true
		}
	}
	switch platform.Constraint(err) {
	case "reservations_holds_an_item_once":
		return AlreadyHeld, true
	case "reservations_expire_within_a_month":
		return BadExpiry, true
	}
	return 0, false
}

// MaxReferenceLength bounds the reference of a receipt or an adjustment, in characters.
const MaxReferenceLength = 100

func checkReference(reference string) error {
	if n := utf8.RuneCountInString(reference); n > MaxReferenceLength {
		return bad("a reference of %d characters (at most %d)", n, MaxReferenceLength)
	}
	return nil
}

// Receive puts units on the shelf (creating the stock item the first time): one receipt movement
// per line, with the reference (a delivery note, a purchase order).
func (o Ops) Receive(lines Lines, reference string) (*runtime.ExecFuture, error) {
	if err := checkReference(reference); err != nil {
		return nil, err
	}
	in := make([]inventorydb.ReceiptLine, len(lines.lines))
	for i, l := range lines.lines {
		in[i] = inventorydb.ReceiptLine{VariantID: l.Variant, SellerID: l.Seller,
			Quantity: l.Quantity}
	}
	return o.pl.Receive(in, o.tenant, reference).AssertRows(int64(len(in))), nil
}

// Adjust corrects the shelf by delta (not zero, at most MaxQuantity either way: a count found more
// or fewer): AdjustRefused if that would take it below zero or below what is promised (plus the
// backorder limit), or there is no such stock item. It returns the id of the movement.
func (o Ops) Adjust(variant, seller, delta int64,
	reference string) (*runtime.RowFuture[int64], error) {
	if delta == 0 || delta < -MaxQuantity || delta > MaxQuantity {
		return nil, bad("an adjustment of %d", delta)
	}
	if err := checkReference(reference); err != nil {
		return nil, err
	}
	return o.pl.Adjust(delta, o.tenant, variant, seller, reference).AssertFound().Label(
		labelAdjust), nil
}

// SetBackorderLimit sets how many units beyond the shelf may be promised (0: none, at most
// MaxBackorderLimit): BackorderRefused if more is promised than that, or there is no such stock
// item.
func (o Ops) SetBackorderLimit(variant, seller, limit int64) (*runtime.RowFuture[int64], error) {
	if limit < 0 || limit > MaxBackorderLimit {
		return nil, bad("a backorder limit of %d", limit)
	}
	return o.pl.SetBackorderLimit(limit, o.tenant, variant, seller).AssertFound().Label(
		labelBackord), nil
}

// Reserve promises the lines to the holder until expiresAt, all of them or none: OutOfStock if any
// line has no room (the shelf plus the backorder limit, minus what is promised), AlreadyHeld if the
// holder holds the item already, BadExpiry if expiresAt is not in the future or beyond
// MaxReservationLife. Of any number of concurrent reservations of the last unit exactly one wins.
func (o Ops) Reserve(holder Holder, expiresAt time.Time, lines Lines) *runtime.ExecFuture {
	in := make([]inventorydb.ReservationLine, len(lines.lines))
	for i, l := range lines.lines {
		in[i] = inventorydb.ReservationLine{VariantID: l.Variant, SellerID: l.Seller,
			Quantity: l.Quantity}
	}
	return o.pl.Reserve(in, o.tenant, string(holder), expiresAt.UTC()).AssertRows(
		int64(len(in))).Label(labelReserve)
}

// Release gives back the holder's active reservations (nothing is wrong if it has none: a release
// is idempotent) and returns the ids it released.
func (o Ops) Release(holder Holder) *runtime.SliceFuture[Settled] {
	return o.settle(inventorydb.PickHolderQuery(o.tenant, string(holder), MaxLines), "released")
}

// Commit ships the holder's n active reservations (the lines of its order): the units leave the
// shelf and the promise. It is all or nothing (the pipeline is rolled back otherwise):
// NothingToCommit if the holder does not have exactly n active reservations or the shelf lacks
// units for any (a backorder not yet received). It returns the ids it shipped.
func (o Ops) Commit(holder Holder, n int) (*runtime.SliceFuture[Settled], error) {
	if n < 1 || n > MaxLines {
		return nil, bad("%d reservations to ship (1 to %d allowed)", n, MaxLines)
	}
	return o.settle(inventorydb.PickHolderQuery(o.tenant, string(holder), MaxLines),
		"committed").AssertRows(int64(n)).Label(labelCommit), nil
}

// ExpireDue gives back the active reservations that expire at or before dueBefore, the earliest
// first, at most limit of them, clamped to 1..MaxPage (a sweep runs it until it returns fewer), and
// returns the ids.
func (o Ops) ExpireDue(dueBefore time.Time, limit int) *runtime.SliceFuture[Settled] {
	return o.settle(inventorydb.PickDueQuery(o.tenant, dueBefore.UTC(), page(limit)), "expired")
}

func (o Ops) settle(picked runtime.Query, outcome string) *runtime.SliceFuture[Settled] {
	return o.pl.Settle(o.tenant, picked, outcome)
}

// ReservationsOf lists the holder's reservations, in any status, by stock item.
func (o Ops) ReservationsOf(holder Holder) *runtime.SliceFuture[Reservation] {
	return o.pl.ReservationsOf(o.tenant, string(holder), MaxLines)
}

func page(limit int) int64 { return int64(min(max(limit, 1), MaxPage)) }

// Ledger lists up to limit movements of a stock item with ids after afterID, oldest first.
func (o Ops) Ledger(stockItem, afterID int64, limit int) *runtime.SliceFuture[Movement] {
	return o.pl.Ledger(o.tenant, stockItem, afterID, page(limit))
}

// Reconcile reads what the ledger and the reservations say of up to limit stock items with ids
// after afterID (see Consistent).
func (o Ops) Reconcile(afterID int64, limit int) *runtime.SliceFuture[Reconciliation] {
	return o.pl.Reconcile(o.tenant, afterID, page(limit))
}

// StockOf reads the stock of between 1 and MaxLines variants (positive ids), as Availability
// defines it. A variant with no stock item has no row.
func (o Ops) StockOf(variants []int64) (*runtime.SliceFuture[Stock], error) {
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
