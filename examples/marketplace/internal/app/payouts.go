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
// how many payouts it opens.
const MaxPayoutPage = 1000

// Run counts what a payout run did: suborders whose money was released and payouts opened.
type Run struct{ Released, Opened int }

// PayOut is the payout run of one marketplace: the money of the suborders that can no longer be
// returned is released to their sellers, and each seller who is owed something and has no payout
// under way gets one, with the workflow that sends it. A round trip, one transaction, does page of
// each (1 to MaxPayoutPage), payouts once the releases are done, so that each is of all that its
// seller is due; a full page is followed by another. A run does what was due when it began, and
// ends; what another transaction holds or changes as it runs is left to a later run. A run is safe
// beside any other, and may be repeated: what it released and opened is done. attempt bounds each
// round trip; an error says how far the run got.
func (s *Payments) PayOut(ctx context.Context, tenant platform.TenantID, page int,
	attempt time.Duration) (run Run, err error) {
	if page < 1 || page > MaxPayoutPage || attempt <= 0 {
		return run, fmt.Errorf("app: payout run: a page of %d and an attempt of %v: want 1 to "+
			"%d and a positive duration", page, attempt, MaxPayoutPage)
	}
	var before *time.Time
	for {
		released, opened, err := s.payOutPage(ctx, tenant, before, page, attempt)
		if err != nil {
			return run, fmt.Errorf("app: payout run of tenant %d: %w", tenant, err)
		}
		run.Released += int(released)
		run.Opened += int(opened.Opened)
		before = &opened.Before
		if released < int64(page) && opened.Due < int64(page) {
			return run, nil
		}
	}
}

func (s *Payments) payOutPage(ctx context.Context, tenant platform.TenantID, before *time.Time,
	page int, attempt time.Duration) (int64, ledger.Opened, error) {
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
		opened = books.OpenPayouts(freed, before, page)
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
	err = walk(ctx, control, page, all, func(id int64) error {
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
	})
	return total, err
}

// AdvancePayout takes a requested payout one step further, as AdvanceRefund does a refund: it asks
// the provider, which sends the money once under the payout's key however often it is asked, and
// records what it says. It returns the payout as it then is, which is still requested when the
// provider has not decided or the call went unanswered (an error). A payout that ended is returned
// as it is, and any number of workers may repeat it at once. ErrNotFound when there is no such
// payout, ErrUnconfirmed when the provider's answer is not about this money, ErrUnrecorded when the
// provider sent it and recording that failed.
func (s *Payments) AdvancePayout(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (ledger.Payout, error) {
	var reading ledger.PayoutReading
	if err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = ledger.In(p, tenant).Payout(id)
		return nil
	}); err != nil {
		return ledger.Payout{}, err
	}
	out, err := reading.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return ledger.Payout{}, ErrNotFound
	}
	if err != nil || out.Status != ledger.PayoutRequested {
		return out, err
	}
	report, err := s.provider.Payout(ctx, fmt.Sprintf("payout:%v", out.ID),
		payments.Payee{Tenant: tenant, Seller: out.Seller}, out.Amount)
	if err != nil {
		return out, err
	}
	if report.Amount == out.Amount {
		switch report.State {
		case payments.StatePaid:
			after, err := s.endPayout(ctx, tenant, out, ledger.PayoutPaid)
			if err != nil {
				err = fmt.Errorf("%w: payout %v: %w", ErrUnrecorded, out.ID, err)
			}
			return after, err
		case payments.StateDeclined:
			return s.endPayout(ctx, tenant, out, ledger.PayoutFailed)
		case payments.StatePending:
			return out, nil
		}
	}
	return out, fmt.Errorf("%w: payout %v of %v is requested and %s says %q of %v",
		ErrUnconfirmed, out.ID, out.Amount, s.provider.Name(), report.State, report.Amount)
}

// endPayout records the provider's word on the payout, with its journal when the money was sent, in
// one transaction and one round trip. A payout that another worker ended first is returned as it
// is.
func (s *Payments) endPayout(ctx context.Context, tenant platform.TenantID, out ledger.Payout,
	to ledger.PayoutStatus) (ledger.Payout, error) {
	var (
		ended *sqlgen.Try[*sqlgen.Pipeline]
		after ledger.PayoutReading
	)
	if err := s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		ended = p.Try(func(p *sqlgen.Pipeline) { ledger.In(p, tenant).EndPayout(out.ID, to) })
		after = ledger.In(p, tenant).Payout(out.ID)
		return nil
	}); err != nil {
		return out, err
	}
	now, err := after.Get()
	if err != nil {
		return out, err
	}
	if err := ended.Err(); err != nil && !ledger.IsStale(err) {
		return now, err
	}
	return now, nil
}
