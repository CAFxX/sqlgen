package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/CAFxX/sqlgen"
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

// Finding is something a pass could not settle.
type Finding struct {
	Tenant  platform.TenantID
	Payment platform.PublicID
	// Status is where the payment stands; "" for a disputed notification.
	Status payments.Status
	// Provider and Event name a disputed notification (payments.Dispute) within its tenant: who
	// sent it and its id of it. "" for an unfinished payment.
	Provider, Event string
	Err             error // why
}

// NeedsPerson reports that someone has to look: the provider's word does not show what became of
// the money (ErrUnconfirmed) or does not fit the marketplace's record, or the capture was begun and
// the pass could not end it, so that the money may have been taken. The next pass tries every
// unfinished payment again.
func (f Finding) NeedsPerson() bool {
	return f.Event != "" || f.Status == payments.Capturing || errors.Is(f.Err, ErrUnconfirmed)
}

// Tally counts what a pass came across: payments it took to their end, payments it left open, and
// disputed notifications.
type Tally struct{ Ended, Open, Disputed int }

// Reconcile is one pass over what is left over, in every marketplace. First every disputed
// notification is reported, which costs no call to the provider. Then a payment that is not final
// Grace after its window ended is advanced until it ends or stops moving, whatever was to take it
// there: a workflow that gave up or that DBOS marked failed, one left to an executor that is gone,
// or none. It is Advance, under the rules of every attempt: nothing is concluded from an answer
// that does not show what became of the money, and it is safe beside the payment's own workflow.
// found is called with each thing that remains.
//
// control is the control plane's database (platform.RoleOperator), which is only read: each payment
// changes in its own tenant's scope. A pass is one attempt at a time, over the payments that were
// due when it began; it ends early with ctx or when control fails.
func (s *Payments) Reconcile(ctx context.Context, control *platform.DB, r Reconciliation,
	found func(Finding)) (Tally, error) {
	var tally Tally
	if r.Grace < 0 || r.Attempt <= 0 || r.Page < 1 || r.Page > MaxReconciliationPage {
		return tally, fmt.Errorf("app: %+v: want a Grace of 0 or more, a positive Attempt and a "+
			"Page of 1 to %d", r, MaxReconciliationPage)
	}
	disputed := func(c payments.Control,
		after *payments.Dispute) *sqlgen.SliceFuture[payments.Dispute] {
		return c.Disputed(after, r.Page)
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
	unfinished := func(c payments.Control,
		after *payments.Unfinished) *sqlgen.SliceFuture[payments.Unfinished] {
		return c.Unfinished(r.Grace, after, r.Page)
	}
	err := walk(ctx, control, r.Page, unfinished, func(u payments.Unfinished) error {
		f := Finding{Tenant: platform.TenantID(u.TenantID), Payment: u.PublicID}
		var in payments.Intent
		in, f.Err = s.finish(ctx, f.Tenant, u, r.Attempt)
		if in.Status.Final() {
			tally.Ended++
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err // the pass was cut short: that says nothing of the payment
		}
		if f.Status = in.Status; f.Status == "" { // it could not even be read
			f.Status = payments.Status(u.Status)
		}
		tally.Open++
		found(f)
		return nil
	})
	return tally, err
}

// walk visits the rows of a control-plane query, a page of at most size at a time, each page after
// the last row of the one before.
func walk[T any](ctx context.Context, control *platform.DB, size int,
	read func(payments.Control, *T) *sqlgen.SliceFuture[T], visit func(T) error) error {
	var last *T
	for {
		var rows *sqlgen.SliceFuture[T]
		if err := control.Control(ctx, func(p *sqlgen.Pipeline) error {
			rows = read(payments.Across(p), last)
			return nil
		}); err != nil {
			return fmt.Errorf("app: reconcile: %w", err)
		}
		page, err := rows.Get()
		if err != nil {
			return fmt.Errorf("app: reconcile: %w", err)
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

// finish advances the payment until it is final or does not move: it changes state a bounded
// number of times.
func (s *Payments) finish(ctx context.Context, tenant platform.TenantID, u payments.Unfinished,
	attempt time.Duration) (payments.Intent, error) {
	version := int(u.Version)
	for {
		bounded, cancel := context.WithTimeout(ctx, attempt)
		after, err := s.Advance(bounded, tenant, u.PublicID)
		cancel()
		if err != nil || after.Status.Final() || after.Version <= version {
			return after, err
		}
		version = after.Version
	}
}
