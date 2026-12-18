package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Reconciliation says how a pass of Payments.Reconcile goes about it.
type Reconciliation struct {
	// Grace is how long past the end of its window a payment is left to whoever is taking it.
	Grace time.Duration
	// Idle is how long a payment, refund or payout that is not final may go with no answer of the
	// provider recorded about it before it is handed back to a new workflow: longer than a
	// workflow waits between two attempts, and an attempt, so that a live one is left alone; and
	// times 2^n after its n-th hand-back since it last moved. At least a microsecond, the
	// database's resolution.
	Idle time.Duration
	// Page is how many rows are read in a round trip, and how many of a kind are handed back in a
	// marketplace in a pass, 1 to MaxReconciliationPage.
	Page int
}

// MaxReconciliationPage bounds Reconciliation.Page.
const MaxReconciliationPage = 1000

// Finding is something a pass of Payments.Reconcile, of Fulfillment.Sweep or of the payout runs
// could not settle. A finding of a tenant alone is of its payout run (ErrNotPaidOut), or of its
// sweep (ErrNotSwept).
type Finding struct {
	Tenant  platform.TenantID
	Payment platform.PublicID // zero when it is about no payment
	// Status is where an unfinished payment stands.
	Status payments.Status
	// Refund is the refund the finding is about, and where it stands.
	Refund       platform.PublicID
	RefundStatus payments.RefundStatus
	// Suborder is whose shipment a sweep could not cancel, Return the return it could not expire,
	// Seller whom a payout run could not pay (and Suborder, if not zero, of whose money it could
	// not release): the database refused it, or another transaction held it (ErrHeld).
	Suborder, Return platform.PublicID
	Seller           int64
	// Payout is the payout the finding is about, and where it stands.
	Payout       platform.PublicID
	PayoutStatus ledger.PayoutStatus
	// HandBacks is how many times reconciliation has handed the payment, refund or payout back
	// since it last moved, this time included (8 at most); 0 when it was not handed back.
	HandBacks int
	// Provider and Event name a disputed notification (payments.Dispute) within its tenant: who
	// sent it and its id of it. "" for an unfinished payment.
	Provider, Event string
	Err             error // why
}

// NeedsPerson reports that someone has to look: money is held or has moved and the marketplace's
// record does not settle it. The provider's word does not show what became of it (ErrUnconfirmed)
// or does not fit the record; a capture was begun and its work stopped, so that the money may have
// been taken; a refund was declined, so that the buyer has not had the money back, or a payout
// failed, so that the seller has not had theirs; a refund or payout was sent and not recorded
// (ErrUnrecorded); the database refused to cancel an overdue shipment or expire an overdue return,
// to release a seller's money or pay a seller (not another transaction: ErrHeld), or a
// marketplace's sweep or payout run failed (ErrNotSwept, ErrNotPaidOut), so that a buyer may have
// neither the goods nor the money, a return stays open or a seller goes unpaid; or a payout run or
// a sweep stopped at its limit (ErrRunCapped), so that sellers may go unpaid or buyers wait; or
// reconciliation handed it back again (HandBacks of 2 or more), so that its workflows stopped
// twice since it last moved, or gave it up (ErrGivenUp). What is unfinished is tried again, by its
// workflow or the next pass, unless it was given up.
func (f Finding) NeedsPerson() bool {
	return f.Event != "" || f.Status == payments.Capturing ||
		f.RefundStatus == payments.RefundDeclined || f.PayoutStatus == ledger.PayoutFailed ||
		(f.Suborder != platform.PublicID{} || f.Return != platform.PublicID{} || f.Seller != 0) &&
			!errors.Is(f.Err, ErrHeld) ||
		errors.Is(f.Err, ErrUnconfirmed) || errors.Is(f.Err, ErrUnrecorded) ||
		errors.Is(f.Err, ErrRunCapped) || errors.Is(f.Err, ErrNotSwept) ||
		errors.Is(f.Err, ErrNotPaidOut) || f.HandBacks > 1
}

// ErrGivenUp is the error of a finding of a payment, refund or payout that stopped after its eighth
// hand-back since it last moved: none is enqueued for it until it moves or a person resets its
// handbacks (as the application, in its marketplace's scope), and it is reported again every 2^8
// Idle until then.
var ErrGivenUp = errors.New("app: handed back eight times with no move since: given up")

// ErrHandedBack is the error of a finding of a payment, refund or payout whose work had stopped,
// which a pass handed back to a new workflow (named in the error).
var ErrHandedBack = errors.New("app: no answer was recorded about it for too long: handed back")

// Tally counts what a pass came across: payments, refunds and payouts whose work had stopped,
// which it handed back, or gave up, disputed notifications, and declined refunds nobody has
// resolved.
type Tally struct{ HandedBack, GivenUp, Disputed, Declined int }

// Reconcile is one pass over what is left over, in every marketplace; it asks the provider nothing.
// Every disputed notification, and every declined refund that nobody has resolved (the operator,
// with an UPDATE of the refund's resolution), is reported. Every payment, refund and payout whose
// work stopped, whatever stopped it (a workflow that gave up or that DBOS marked failed, one left
// to an executor that is gone, or none), is handed back to a new workflow and reported
// (ErrHandedBack): a payment not final Grace after its window, a refund or payout still requested,
// about which no attempt has recorded an answer for Idle. The workflow takes it on under the rules
// of every attempt, and is safe beside one that is still alive. Each hand-back since the item last
// moved doubles the wait before the next (Idle times 2^HandBacks, payments.Ops.HandBack); one due
// after the eighth is given up and reported (ErrGivenUp), and again every 2^8 Idle. So however
// long a provider is away, an item has eight hand-backs at most in a state, and is not lost from
// sight. found is called with each finding.
//
// control is the control plane's database (platform.RoleOperator), which is only read: a page of
// every list in one round trip at a time. What is handed back is handed back in its tenant's scope,
// as the application (the operator has no rights on DBOS's tables), in one round trip for each
// marketplace and kind (payment, refund, payout) with any, at most Page of them: the next pass
// hands back the rest. A pass ends early with ctx, or when control or a hand-back fails, which
// changes nothing of what that round trip was to hand back.
func (s *Payments) Reconcile(ctx context.Context, control *platform.DB, r Reconciliation,
	found func(Finding)) (Tally, error) {
	var tally Tally
	if r.Grace < 0 || r.Idle < time.Microsecond || r.Page < 1 || r.Page > MaxReconciliationPage {
		return tally, fmt.Errorf("app: %+v: want a Grace of 0 or more, an Idle of a microsecond "+
			"or more and a Page of 1 to %d", r, MaxReconciliationPage)
	}
	handed := func(f Finding, workflow *string, handBacks int32) {
		f.HandBacks = int(handBacks)
		if workflow == nil {
			f.Err = ErrGivenUp
			tally.GivenUp++
		} else {
			f.Err = fmt.Errorf("%w to workflow %s", ErrHandedBack, *workflow)
			tally.HandedBack++
		}
		found(f)
	}
	disputes := pages(func(p *sqlgen.Pipeline,
		after *payments.Dispute) *sqlgen.SliceFuture[payments.Dispute] {
		return payments.Across(p).Disputed(after, r.Page)
	}, func(d payments.Dispute) error {
		f := Finding{Tenant: platform.TenantID(d.TenantID), Payment: d.Payment,
			Provider: d.Provider, Event: d.ProviderEventID,
			Err: errors.New("app: a notification was rejected")}
		if d.Reason != nil {
			f.Err = fmt.Errorf("app: a notification was rejected: %s", *d.Reason)
		}
		tally.Disputed++
		found(f)
		return nil
	})
	declined := pages(func(p *sqlgen.Pipeline,
		after *payments.DeclinedRefund) *sqlgen.SliceFuture[payments.DeclinedRefund] {
		return payments.Across(p).DeclinedRefunds(after, r.Page)
	}, func(d payments.DeclinedRefund) error {
		tally.Declined++
		found(Finding{Tenant: platform.TenantID(d.TenantID), Payment: d.Payment,
			Refund: d.PublicID, RefundStatus: payments.RefundDeclined,
			Err: errors.New("app: a refund was declined")})
		return nil
	})
	stalledPayments := pages(func(p *sqlgen.Pipeline,
		after *payments.Stall) *sqlgen.SliceFuture[payments.Stall] {
		return payments.Across(p).StalledPayments(r.Grace, r.Idle, after, r.Page)
	}, func(st payments.Stall) error {
		t := platform.TenantID(st.TenantID)
		return handBack(ctx, s.db, t, func(
			p *sqlgen.Pipeline) *sqlgen.SliceFuture[payments.HandedBack] {
			return payments.In(p, t).HandBack(st, r.Idle, r.Page)
		}, func(h payments.HandedBack) {
			handed(Finding{Tenant: t, Payment: h.PublicID, Status: payments.Status(h.Status)},
				h.WorkflowID, h.Handbacks)
		})
	})
	stalledRefunds := pages(func(p *sqlgen.Pipeline,
		after *payments.RefundStall) *sqlgen.SliceFuture[payments.RefundStall] {
		return payments.Across(p).StalledRefunds(r.Idle, after, r.Page)
	}, func(st payments.RefundStall) error {
		t := platform.TenantID(st.TenantID)
		return handBack(ctx, s.db, t, func(
			p *sqlgen.Pipeline) *sqlgen.SliceFuture[payments.HandedBackRefund] {
			return payments.In(p, t).HandBackRefunds(st, r.Idle, r.Page)
		}, func(h payments.HandedBackRefund) {
			handed(Finding{Tenant: t, Payment: h.Payment, Refund: h.PublicID,
				RefundStatus: payments.RefundRequested}, h.WorkflowID, h.Handbacks)
		})
	})
	stalledPayouts := pages(func(p *sqlgen.Pipeline,
		after *ledger.PayoutStall) *sqlgen.SliceFuture[ledger.PayoutStall] {
		return ledger.Across(p).StalledPayouts(r.Idle, after, r.Page)
	}, func(st ledger.PayoutStall) error {
		t := platform.TenantID(st.TenantID)
		return handBack(ctx, s.db, t, func(
			p *sqlgen.Pipeline) *sqlgen.SliceFuture[ledger.HandedBackPayout] {
			return ledger.In(p, t).HandBackPayouts(st, r.Idle, r.Page)
		}, func(h ledger.HandedBackPayout) {
			handed(Finding{Tenant: t, Payout: h.PublicID, PayoutStatus: ledger.PayoutRequested},
				h.WorkflowID, h.Handbacks)
		})
	})
	err := walk(ctx, control, r.Page, disputes, declined, stalledPayments, stalledRefunds,
		stalledPayouts)
	return tally, err
}

// handBack hands back the tenant's work of a kind that had stopped by a stall's cutoffs (queue),
// in its scope and one round trip, and reports each thing handed back or given up.
func handBack[T any](ctx context.Context, db *platform.DB, tenant platform.TenantID,
	queue func(*sqlgen.Pipeline) *sqlgen.SliceFuture[T], report func(T)) error {
	var rows *sqlgen.SliceFuture[T]
	if err := db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		rows = queue(p)
		return nil
	}); err != nil {
		return fmt.Errorf("app: hand back the work of tenant %d: %w", tenant, err)
	}
	handed, err := rows.Get()
	if err != nil {
		return fmt.Errorf("app: hand back the work of tenant %d: %w", tenant, err)
	}
	for _, h := range handed {
		report(h)
	}
	return nil
}

// list is a control-plane query that a pass reads a page at a time, each page after the last row
// of the one before, and what the pass does with each row.
type list[T any] struct {
	read  func(*sqlgen.Pipeline, *T) *sqlgen.SliceFuture[T]
	visit func(T) error
	last  *T                     // of the page before; nil before the first
	rows  *sqlgen.SliceFuture[T] // the page queued
	done  bool                   // the last page was short: there is no more
}

// pages is the list of what read reads, which visit is called with.
func pages[T any](read func(*sqlgen.Pipeline, *T) *sqlgen.SliceFuture[T],
	visit func(T) error) *list[T] {
	return &list[T]{read: read, visit: visit}
}

// paged is a list of any rows, as walk takes it.
type paged interface {
	finished() bool
	queue(p *sqlgen.Pipeline)
	take(size int) error
}

func (l *list[T]) finished() bool { return l.done }

func (l *list[T]) queue(p *sqlgen.Pipeline) { l.rows = l.read(p, l.last) }

// take visits the page queued.
func (l *list[T]) take(size int) error {
	page, err := l.rows.Get()
	if err != nil {
		return fmt.Errorf("app: list what is left over: %w", err)
	}
	for _, row := range page {
		if err := l.visit(row); err != nil {
			return err
		}
	}
	if l.done = len(page) < size; !l.done {
		l.last = &page[len(page)-1]
	}
	return nil
}

// walk visits the rows of the lists, of each a page of at most size at a time: the next page of
// every list that may have more in one round trip of the control plane, until none has.
func walk(ctx context.Context, control *platform.DB, size int, lists ...paged) error {
	for {
		var open []paged
		for _, l := range lists {
			if !l.finished() {
				open = append(open, l)
			}
		}
		if len(open) == 0 {
			return nil
		}
		if err := control.Control(ctx, func(p *sqlgen.Pipeline) error {
			for _, l := range open {
				l.queue(p)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("app: list what is left over: %w", err)
		}
		for _, l := range open {
			if err := l.take(size); err != nil {
				return err
			}
		}
	}
}
