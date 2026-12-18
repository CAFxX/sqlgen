package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
)

// MaxPayoutPage bounds the page of a payout run: how many suborders one transaction releases and
// how many sellers it pays.
const MaxPayoutPage = 1000

// MaxRunPages bounds the pages, and so the round trips, of a payout run or a sweep of one
// marketplace.
const MaxRunPages = 10_000

// ErrRunCapped is the error of a payout run, or of a marketplace's sweep, that made MaxRunPages
// pages and may not be done. What it did is done. The next payout run goes on with the releases,
// but takes the sellers from the first again: those after the pages' last seller are reached only
// with a larger page. The next sweep goes on with what is overdue.
var ErrRunCapped = errors.New("app: the run stopped at its limit of pages")

// Run counts what a payout run did: suborders whose money was released and payouts opened.
type Run struct{ Released, Opened int }

// PayOut is the payout run of one marketplace: the money of the suborders that can no longer be
// returned is released to their sellers, and each seller who is owed something and has no payout
// under way gets one, with the workflow that sends it. A round trip, one transaction, is a page
// (1 to MaxPayoutPage): it releases at most page suborders and, once the releases are done, so that
// each payout is of all that its seller is due, pays the next page sellers by id. A run does what
// was due when it began, opens at most one payout to a seller, and ends, after MaxRunPages pages at
// the latest (ErrRunCapped); what another transaction holds or changes as it runs is left to a
// later run. A run is safe beside any other, and may be repeated: what it released and opened is
// done. attempt bounds each round trip; an error says how far the run got.
func (s *Payments) PayOut(ctx context.Context, tenant platform.TenantID, page int,
	attempt time.Duration) (run Run, err error) {
	if page < 1 || page > MaxPayoutPage || attempt <= 0 {
		return run, fmt.Errorf("app: payout run: a page of %d and an attempt of %v: want 1 to "+
			"%d and a positive duration", page, attempt, MaxPayoutPage)
	}
	var (
		before *time.Time
		seller int64 // the last one paid or passed over
	)
	for range s.runPages {
		released, at, err := s.payOutPage(ctx, tenant, before, seller, page, attempt)
		if err != nil {
			return run, fmt.Errorf("app: payout run of tenant %d: %w", tenant, err)
		}
		run.Released += int(released)
		run.Opened += int(at.Opened)
		before, seller = &at.Before, at.LastSeller
		if released < int64(page) && at.Sellers < int64(page) {
			return run, nil
		}
	}
	return run, fmt.Errorf("%w: %d of %d for tenant %d, as far as seller %d", ErrRunCapped,
		s.runPages, page, tenant, seller)
}

func (s *Payments) payOutPage(ctx context.Context, tenant platform.TenantID, before *time.Time,
	afterSeller int64, page int, attempt time.Duration) (int64, ledger.Opened, error) {
	ctx, cancel := context.WithTimeout(ctx, attempt)
	defer cancel()
	var (
		released *sqlgen.RowFuture[int64]
		opened   *sqlgen.RowFuture[ledger.Opened]
	)
	if err := s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		books := ledger.In(p, tenant)
		freed := fulfillment.In(p, tenant).Release(before, payments.HeldSuborders(tenant), page)
		released = books.PostReleases(freed)
		opened = books.OpenPayouts(freed, before, afterSeller, page)
		return nil
	}); err != nil {
		return 0, ledger.Opened{}, err
	}
	n, err := released.Get()
	if err != nil {
		return 0, ledger.Opened{}, err
	}
	o, err := opened.Get()
	return n, o, err
}

// PayOutAll is the payout run (PayOut) of every marketplace, one after another. control is the
// control plane's database (platform.RoleOperator), which is only read. A marketplace whose run
// fails is told to found, and the next run tries it again; the pass ends early with ctx or when
// control fails.
func (s *Payments) PayOutAll(ctx context.Context, control *platform.DB, page int,
	attempt time.Duration, found func(Finding)) (total Run, err error) {
	if page < 1 || page > MaxPayoutPage || attempt <= 0 {
		return total, fmt.Errorf("app: payout runs: a page of %d and an attempt of %v: want 1 "+
			"to %d and a positive duration", page, attempt, MaxPayoutPage)
	}
	all := func(p *sqlgen.Pipeline, after *int64) *sqlgen.SliceFuture[int64] {
		var last platform.TenantID
		if after != nil {
			last = platform.TenantID(*after)
		}
		return tenants.After(p, last, page)
	}
	err = walk(ctx, control, page, pages(all, func(id int64) error {
		run, err := s.PayOut(ctx, platform.TenantID(id), page, attempt)
		total.Released += run.Released
		total.Opened += run.Opened
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			found(Finding{Tenant: platform.TenantID(id), Err: err})
		}
		return nil
	}))
	return total, err
}

// BeginPayout is the first work item of a payout's workflow, as BeginRefund is of a refund's.
func (s *Payments) BeginPayout(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.PayoutItem, ledger.PayoutStatus, error) {
	var reading ledger.PayoutReading
	if err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = ledger.In(p, tenant).Payout(id)
		return nil
	}); err != nil {
		return payments.PayoutItem{}, "", err
	}
	out, err := reading.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return payments.PayoutItem{}, "", ErrNotFound
	} else if err != nil {
		return payments.PayoutItem{}, "", err
	}
	item, err := s.items.SealPayout(payments.PayoutItemOf(tenant, out.ID, out.Seller, out.Amount))
	return item, out.Status, err
}

// AttemptPayout takes the payout a work item is about one step further, as AttemptRefund does a
// refund: it asks the provider to send the money (once under the payout's key, however often it
// is asked) and records the answer in one round trip, in which the database decides what it means
// (ledger.PayoutSeen): sent, which posts its journal; refused, which posts nothing (the seller is
// still owed, and a later run pays); not decided yet; or no news. It returns the payout's state
// after it, with the errors of AttemptRefund.
func (s *Payments) AttemptPayout(ctx context.Context,
	item payments.PayoutItem) (ledger.PayoutStatus, error) {
	if err := s.items.VerifyPayout(item); err != nil {
		return "", err
	}
	amount, err := item.Amount()
	if err != nil {
		return "", err
	}
	report, err := s.provider.Payout(ctx, fmt.Sprintf("payout:%v", item.Payout), item.Payee(),
		amount)
	if err != nil {
		return ledger.PayoutRequested, err
	}
	tenant, id := item.Tenant, item.Payout
	var (
		seen ledger.PayoutObservation
		e    ending
	)
	err = s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		seen = ledger.In(p, tenant).ObservePayout(id, report)
		e = end(p, seen.Ended(), seen.Sends(), seen.Refuses(), seen.Waits(),
			func(p *sqlgen.Pipeline) { ledger.In(p, tenant).EndPayout(id, ledger.PayoutPaid) },
			func(p *sqlgen.Pipeline) { ledger.In(p, tenant).EndPayout(id, ledger.PayoutFailed) })
		return nil
	})
	sent := report.State == payments.StatePaid && report.Amount == amount
	status, err := payoutEnds.after(e, err, sent, seen.Status)
	switch {
	case errors.Is(err, ErrUnconfirmed):
		err = fmt.Errorf("%w: payout %v of %v is %s and %s says %q of %v", err, id, amount,
			status, s.provider.Name(), report.State, report.Amount)
	case err != nil:
		err = fmt.Errorf("app: payout %v: %w", id, err)
	}
	return status, err
}
