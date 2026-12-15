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
	// Attempt bounds each step taken on a payment, the provider's calls included.
	Attempt time.Duration
	// Page is how many rows are read at a time, 1 to MaxReconciliationPage.
	Page int
}

// MaxReconciliationPage bounds Reconciliation.Page.
const MaxReconciliationPage = 1000

// Finding is something a pass of Payments.Reconcile, of Fulfillment.Sweep or of the payout runs
// could not settle. A finding of a tenant alone is of its payout run.
type Finding struct {
	Tenant  platform.TenantID
	Payment platform.PublicID // zero when it is about no payment
	// Status is where an unfinished payment stands.
	Status payments.Status
	// Refund is the refund the finding is about, and where it stands.
	Refund       platform.PublicID
	RefundStatus payments.RefundStatus
	// Suborder is whose shipment a sweep could not cancel, Return the return it could not expire.
	Suborder, Return platform.PublicID
	// Payout is the payout the finding is about, and where it stands.
	Payout       platform.PublicID
	PayoutStatus ledger.PayoutStatus
	// Provider and Event name a disputed notification (payments.Dispute) within its tenant: who
	// sent it and its id of it. "" for an unfinished payment.
	Provider, Event string
	Err             error // why
}

// NeedsPerson reports that someone has to look: money is held or has moved and the marketplace's
// record does not settle it. The provider's word does not show what became of it (ErrUnconfirmed)
// or does not fit the record; the capture was begun and the pass could not end it, so that the
// money may have been taken; a refund was declined, so that the buyer has not had the money back,
// or a payout failed, so that the seller has not had theirs;
// a refund or payout was sent and not recorded (ErrUnrecorded); an overdue shipment was not
// canceled, so that the buyer has neither the goods nor the money; or a payout run stopped at its
// limit (ErrRunCapped), so that sellers may go unpaid. The next pass tries again what is
// unfinished.
func (f Finding) NeedsPerson() bool {
	return f.Event != "" || f.Status == payments.Capturing ||
		f.RefundStatus == payments.RefundDeclined || f.PayoutStatus == ledger.PayoutFailed ||
		f.Suborder != platform.PublicID{} ||
		errors.Is(f.Err, ErrUnconfirmed) || errors.Is(f.Err, ErrUnrecorded) ||
		errors.Is(f.Err, ErrRunCapped)
}

// Tally counts what a pass came across: payments, refunds and payouts it took to their end and
// those it left open, disputed notifications, and declined refunds nobody has resolved.
type Tally struct{ Ended, Open, Disputed, Declined int }

// Reconcile is one pass over what is left over, in every marketplace. First every disputed
// notification, and every declined refund that nobody has resolved (the operator, with an UPDATE of
// the refund's resolution), is reported, which costs no call to the provider. Then a payment that
// is not final Grace after its window ended is advanced until it ends or stops moving, whatever
// was to take it there: a workflow that gave up or that DBOS marked failed, one left to an executor
// that is gone, or none. It is Attempt, from the work item the list reads with the payment, under
// the rules of every attempt: nothing is concluded from an answer that does not show what became of
// the money, and it is safe beside the payment's own workflow.
// Last, a refund or payout asked for Grace ago that has not ended is taken one step (AttemptRefund,
// AttemptPayout, from the work item read first), in the same way. found is called with each thing
// that remains.
//
// control is the control plane's database (platform.RoleOperator), which is only read: each payment
// changes in its own tenant's scope. A pass is one attempt at a time, over what was due when it
// reached each kind; it ends early with ctx or when control fails.
func (s *Payments) Reconcile(ctx context.Context, control *platform.DB, r Reconciliation,
	found func(Finding)) (Tally, error) {
	var tally Tally
	if r.Grace < 0 || r.Attempt <= 0 || r.Page < 1 || r.Page > MaxReconciliationPage {
		return tally, fmt.Errorf("app: %+v: want a Grace of 0 or more, a positive Attempt and a "+
			"Page of 1 to %d", r, MaxReconciliationPage)
	}
	disputed := func(p *sqlgen.Pipeline,
		after *payments.Dispute) *sqlgen.SliceFuture[payments.Dispute] {
		return payments.Across(p).Disputed(after, r.Page)
	}
	if err := walk(ctx, control, r.Page, disputed, func(d payments.Dispute) error {
		f := Finding{Tenant: platform.TenantID(d.TenantID), Payment: d.Payment,
			Provider: d.Provider, Event: d.ProviderEventID,
			Err: errors.New("app: a notification was rejected")}
		if d.Reason != nil {
			f.Err = fmt.Errorf("app: a notification was rejected: %s", *d.Reason)
		}
		tally.Disputed++
		found(f)
		return nil
	}); err != nil {
		return tally, err
	}
	declined := func(p *sqlgen.Pipeline,
		after *payments.DeclinedRefund) *sqlgen.SliceFuture[payments.DeclinedRefund] {
		return payments.Across(p).DeclinedRefunds(after, r.Page)
	}
	if err := walk(ctx, control, r.Page, declined, func(d payments.DeclinedRefund) error {
		tally.Declined++
		found(Finding{Tenant: platform.TenantID(d.TenantID), Payment: d.Payment,
			Refund: d.PublicID, RefundStatus: payments.RefundDeclined,
			Err: errors.New("app: a refund was declined")})
		return nil
	}); err != nil {
		return tally, err
	}
	unfinished := func(p *sqlgen.Pipeline,
		after *payments.Unfinished) *sqlgen.SliceFuture[payments.Unfinished] {
		return payments.Across(p).Unfinished(r.Grace, after, r.Page)
	}
	if err := walk(ctx, control, r.Page, unfinished, func(u payments.Unfinished) error {
		f := Finding{Tenant: platform.TenantID(u.TenantID), Payment: u.PublicID}
		var item payments.WorkItem
		item, f.Err = s.finish(ctx, u, r.Attempt)
		if item.Status.Final() {
			tally.Ended++
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err // the pass was cut short: that says nothing of the payment
		}
		if f.Status = item.Status; f.Status == "" { // it could not even be read
			f.Status = payments.Status(u.Status)
		}
		tally.Open++
		found(f)
		return nil
	}); err != nil {
		return tally, err
	}
	refunds := func(p *sqlgen.Pipeline,
		after *payments.UnfinishedRefund) *sqlgen.SliceFuture[payments.UnfinishedRefund] {
		return payments.Across(p).UnfinishedRefunds(r.Grace, after, r.Page)
	}
	if err := walk(ctx, control, r.Page, refunds, func(u payments.UnfinishedRefund) error {
		f := Finding{Tenant: platform.TenantID(u.TenantID), Payment: u.Payment,
			Refund: u.PublicID, RefundStatus: payments.RefundRequested}
		bounded, cancel := context.WithTimeout(ctx, r.Attempt)
		defer cancel()
		var after payments.RefundStatus
		after, f.Err = s.advanceRefund(bounded, f.Tenant, u.PublicID)
		if after.Final() {
			tally.Ended++
			if f.Err != nil { // ended, and an answer that says otherwise
				f.RefundStatus = after
				found(f)
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		tally.Open++
		found(f)
		return nil
	}); err != nil {
		return tally, err
	}
	payouts := func(p *sqlgen.Pipeline,
		after *ledger.UnfinishedPayout) *sqlgen.SliceFuture[ledger.UnfinishedPayout] {
		return ledger.Across(p).UnfinishedPayouts(r.Grace, after, r.Page)
	}
	err := walk(ctx, control, r.Page, payouts, func(u ledger.UnfinishedPayout) error {
		f := Finding{Tenant: platform.TenantID(u.TenantID), Payout: u.PublicID,
			PayoutStatus: ledger.PayoutRequested}
		bounded, cancel := context.WithTimeout(ctx, r.Attempt)
		defer cancel()
		var after ledger.PayoutStatus
		after, f.Err = s.advancePayout(bounded, f.Tenant, u.PublicID)
		if after.Final() {
			tally.Ended++
			// A failed one, as its workflow would have logged; or ended, and an answer that says
			// otherwise.
			if after == ledger.PayoutFailed || f.Err != nil {
				f.PayoutStatus = after
				found(f)
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		tally.Open++
		found(f)
		return nil
	})
	return tally, err
}

// advanceRefund is one step of a refund found by its id: AttemptRefund of the work item read first
// (BeginRefund), unless the refund has ended.
func (s *Payments) advanceRefund(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.RefundStatus, error) {
	item, status, err := s.BeginRefund(ctx, tenant, id)
	if err != nil || status.Final() {
		return status, err
	}
	return s.AttemptRefund(ctx, item)
}

// advancePayout is advanceRefund of a payout.
func (s *Payments) advancePayout(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (ledger.PayoutStatus, error) {
	item, status, err := s.BeginPayout(ctx, tenant, id)
	if err != nil || status.Final() {
		return status, err
	}
	return s.AttemptPayout(ctx, item)
}

// walk visits the rows of a control-plane query, a page of at most size at a time, each page after
// the last row of the one before.
func walk[T any](ctx context.Context, control *platform.DB, size int,
	read func(*sqlgen.Pipeline, *T) *sqlgen.SliceFuture[T], visit func(T) error) error {
	var last *T
	for {
		var rows *sqlgen.SliceFuture[T]
		if err := control.Control(ctx, func(p *sqlgen.Pipeline) error {
			rows = read(p, last)
			return nil
		}); err != nil {
			return fmt.Errorf("app: list what is left over: %w", err)
		}
		page, err := rows.Get()
		if err != nil {
			return fmt.Errorf("app: list what is left over: %w", err)
		}
		for _, row := range page {
			if err := visit(row); err != nil {
				return err
			}
		}
		if len(page) < size {
			return nil
		}
		last = &page[len(page)-1]
	}
}

// finish takes the payment step after step until it is final or does not move: it changes state a
// bounded number of times. It starts from the work item the list read, and reads nothing more.
func (s *Payments) finish(ctx context.Context, u payments.Unfinished,
	attempt time.Duration) (payments.WorkItem, error) {
	item, err := s.items.Seal(payments.UnfinishedItem(u, time.Now()))
	if err != nil {
		return payments.WorkItem{Status: payments.Status(u.Status)}, err
	}
	for {
		bounded, cancel := context.WithTimeout(ctx, attempt)
		next, err := s.attempts(bounded, item)
		cancel()
		if err != nil || next.Call == payments.CallNone || next.Seq <= item.Seq {
			return next, err
		}
		item = next
	}
}
