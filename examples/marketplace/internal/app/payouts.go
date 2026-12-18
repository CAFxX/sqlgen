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

// ErrNotPaidOut is the error of a finding of a marketplace whose payout run failed: its sellers
// wait for the next pass.
var ErrNotPaidOut = errors.New("app: the payout run of a marketplace failed")

// Run counts what a payout run did: suborders whose money was released and payouts opened.
type Run struct{ Released, Opened int }

func (r Run) plus(s Run) Run { return Run{r.Released + s.Released, r.Opened + s.Opened} }

// PayOut is the payout run of one marketplace: the money of the suborders that can no longer be
// returned is released to their sellers, and each seller who is owed something and has no payout
// under way gets one, with the workflow that sends it. A round trip, one transaction, is a page
// (1 to MaxPayoutPage): it releases at most page suborders and, once the releases are done, so that
// each payout is of all that its seller is due, pays the next page sellers by id. A run does what
// was due when it began, opens at most one payout to a seller, and ends, after MaxRunPages pages at
// the latest (ErrRunCapped); what another transaction holds or changes as it runs is left to a
// later run. A run is safe beside any other, and may be repeated: what it released and opened is
// done. attempt bounds each round trip; an error says how far the run got.
//
// A page the database refuses for a suborder or a seller (a row that breaks an invariant: a bug,
// or a hand edit), or that meets another transaction (at each attempt it waits longer than
// RunLockWait for a lock, or deadlocks), is read and run in halves, as a sweep's is (Fulfillment.
// Sweep), down to the one row that fails, which is left out of the rest of the run and told to
// found (with ErrHeld when another transaction held it), at every run until a person mends it; the
// run goes on after the sellers of that page. The instant of a run whose first page fails is that
// of the first page that does not: what comes due meanwhile is paid out too.
func (s *Payments) PayOut(ctx context.Context, tenant platform.TenantID, page int,
	attempt time.Duration, found func(Finding)) (Run, error) {
	if err := payoutBounds(page, attempt, found); err != nil {
		return Run{}, err
	}
	return s.payOutIn(ctx, tenant, nil, page, attempt, found)
}

func payoutBounds(page int, attempt time.Duration, found func(Finding)) error {
	if page < 1 || page > MaxPayoutPage || attempt <= 0 || found == nil {
		return fmt.Errorf("app: payout run: a page of %d, an attempt of %v and found %v: want 1 "+
			"to %d, a positive duration and a function", page, attempt, found != nil,
			MaxPayoutPage)
	}
	return nil
}

// payOutIn is the payout run of the marketplace of what was due at before (nil: now): a page at a
// time until one takes less, but for a page the database refused, which isolate takes apart.
func (s *Payments) payOutIn(ctx context.Context, tenant platform.TenantID, before *time.Time,
	page int, attempt time.Duration, found func(Finding)) (run Run, err error) {
	pick := payoutPick{before: before, limit: page}
	for range s.runPages {
		done, took, err := s.payOutPage(ctx, tenant, pick, attempt)
		if isolable(err) {
			done, took, err = s.isolate(ctx, tenant, &pick, attempt, found, err)
		}
		run = run.plus(done)
		switch {
		case errors.Is(err, errGone):
			return run, nil
		case err != nil:
			return run, fmt.Errorf("app: payout run of tenant %d: %w", tenant, err)
		}
		if took.before != nil {
			pick.before = took.before
		}
		pick.after = took.last
		if !took.more {
			return run, nil
		}
	}
	return run, fmt.Errorf("%w: %d of %d for tenant %d, as far as seller %d", ErrRunCapped,
		s.runPages, page, tenant, pick.after)
}

// payoutTaken is how far a page of a payout run went: whether there may be more (it took a full
// page of suborders or of sellers), the last seller it took, and the instant of the run (nil: not
// said, by a page taken apart).
type payoutTaken struct {
	more   bool
	last   int64
	before *time.Time
}

// payoutPick is what a page of a payout run takes: the suborders it releases (fulfillment.
// Releases) and the sellers it pays (ledger.Payees), of only when it is not nil, and none of
// except.
type payoutPick struct {
	before *time.Time // the instant of the run; nil before its first page, which says it (now)
	after  int64      // the seller the sellers of the page come after
	limit  int
	only   *payoutRows
	except payoutRows
}

// payoutRows names suborders whose money a payout run releases, and sellers it pays, by id.
type payoutRows struct{ suborders, sellers []int64 }

func (r *payoutRows) add(row payoutRow) {
	if row.suborder == 0 {
		r.sellers = append(r.sellers, row.seller)
		return
	}
	r.suborders = append(r.suborders, row.suborder)
}

// payoutRow is a row of a page of a payout run, as isolation takes them apart: a suborder whose
// money it releases (by id and public id) and its seller, or a seller it pays (suborder 0).
type payoutRow struct {
	suborder int64
	public   platform.PublicID
	seller   int64
}

func (p payoutPick) releases() fulfillment.Releases {
	r := fulfillment.Releases{Before: p.before, Limit: p.limit, Except: p.except.suborders}
	if p.only != nil {
		r.Only = &p.only.suborders
	}
	return r
}

func (p payoutPick) payees() ledger.Payees {
	r := ledger.Payees{After: p.after, Limit: p.limit, Except: p.except.sellers}
	if p.only != nil {
		r.Only = &p.only.sellers
	}
	return r
}

// payOutPage is one pipeline of the pick, within attempt.
func (s *Payments) payOutPage(ctx context.Context, tenant platform.TenantID, pick payoutPick,
	attempt time.Duration) (Run, payoutTaken, error) {
	ctx, cancel := context.WithTimeout(ctx, attempt)
	defer cancel()
	var (
		released *sqlgen.RowFuture[int64]
		opened   *sqlgen.RowFuture[ledger.Opened]
	)
	if err := s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		ful, books := fulfillment.In(p, tenant), ledger.In(p, tenant)
		ful.WaitForLocks(s.lockWait)
		freed := ful.Release(pick.releases(), payments.HeldSuborders())
		released = books.PostReleases(freed)
		payees := books.Payees(freed, pick.payees())
		opened = books.OpenPayouts(payees.Arg(), pick.before, pick.after)
		return nil
	}); err != nil {
		return Run{}, payoutTaken{}, err
	}
	var err error
	n, at := platform.Get(&err, released), platform.Get(&err, opened)
	more := n == int64(pick.limit) || at.Sellers == int64(pick.limit)
	return Run{Released: int(n), Opened: int(at.Opened)},
		payoutTaken{more, at.LastSeller, &at.Before}, err
}

// isolate is the error path of a page that failed for a row (isolable): it reads what the page
// would take and takes it apart (isolation). A page's sellers are read before its releases, which
// may owe them more: a page with suborders to release is taken apart for those alone, and the page
// that follows reads and pays the sellers. One of sellers alone is done once taken apart: the run
// goes on after them, so that a payout opened meanwhile, and already ended, is not opened again.
func (s *Payments) isolate(ctx context.Context, tenant platform.TenantID, pick *payoutPick,
	attempt time.Duration, found func(Finding), failed error) (Run, payoutTaken, error) {
	read, cancel := context.WithTimeout(ctx, attempt)
	defer cancel()
	var (
		releasing *sqlgen.SliceFuture[fulfillment.Releasing]
		payees    *sqlgen.RowFuture[string]
	)
	if err := s.db.Write(read, tenant, func(p *sqlgen.Pipeline) error { // LockReleasable locks
		ful := fulfillment.In(p, tenant)
		locked := ful.LockReleasable(pick.releases(), payments.HeldSuborders())
		releasing = ful.Releasing(locked)
		payees = ledger.In(p, tenant).Payees(locked, pick.payees())
		return nil
	}); err != nil {
		return Run{}, payoutTaken{}, err
	}
	var err error
	suborders, text := platform.Get(&err, releasing), platform.Get(&err, payees)
	if err != nil {
		return Run{}, payoutTaken{}, err
	}
	took := payoutTaken{more: len(suborders) > 0, last: pick.after}
	rows := make([]payoutRow, 0, len(suborders))
	for _, r := range suborders {
		rows = append(rows, payoutRow{suborder: r.SuborderID, public: r.PublicID,
			seller: r.SellerID})
	}
	if len(rows) == 0 {
		sellers, err := platform.ParseIDArray(text)
		if err != nil {
			return Run{}, payoutTaken{}, err
		}
		for _, id := range sellers {
			rows = append(rows, payoutRow{seller: id})
		}
		if len(sellers) > 0 {
			took = payoutTaken{more: len(sellers) == pick.limit, last: sellers[len(sellers)-1]}
		}
	}
	done, err := isolation[payoutRow, Run]{
		page: func(only []payoutRow) (Run, error) {
			narrow := *pick
			narrow.only = &payoutRows{}
			for _, r := range only {
				narrow.only.add(r)
			}
			done, _, err := s.payOutPage(ctx, tenant, narrow, attempt)
			return done, err
		},
		leave: pick.except.add,
		leftOut: func() int {
			return len(pick.except.suborders) + len(pick.except.sellers)
		},
		tell: func(r payoutRow, err error) Finding {
			return Finding{Tenant: tenant, Suborder: r.public, Seller: r.seller, Err: err}
		},
		found: found,
	}.isolate(rows, failed)
	if errors.Is(err, errNoneAlone) && len(suborders) > 0 {
		err = nil // another run released them; the sellers are the next page's
	}
	return done, took, err
}

// PayOutAll is the payout run (PayOut) of every marketplace where one has work. control is the
// control plane's database (platform.RoleOperator), which is only read: a round trip lists page
// marketplaces with money to release or a seller to pay at a time (ledger.Control.Payable), and
// each of them is paid out in its own scope, as the application, of what was due when the pass
// began. A marketplace whose run fails (or leaves out more than 64 rows, or makes MaxRunPages
// pages) is told to found (ErrNotPaidOut), and the next pass tries it again; the pass ends early
// with ctx or when control fails.
func (s *Payments) PayOutAll(ctx context.Context, control *platform.DB, page int,
	attempt time.Duration, found func(Finding)) (total Run, err error) {
	if err := payoutBounds(page, attempt, found); err != nil {
		return total, err
	}
	payable := pages(payable(page), func(m ledger.Payable) error {
		tenant := platform.TenantID(m.TenantID)
		run, err := s.payOutIn(ctx, tenant, &m.Before, page, attempt, found)
		total = total.plus(run)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			found(Finding{Tenant: tenant, Err: fmt.Errorf("%w (tenant %d): %w", ErrNotPaidOut,
				tenant, err)})
		}
		return nil
	})
	return total, walk(ctx, control, page, payable)
}

// payable reads a page of the marketplaces where a payout run has work (ledger.Control.Payable).
func payable(page int) func(*sqlgen.Pipeline, *ledger.Payable) *sqlgen.SliceFuture[ledger.Payable] {
	return func(p *sqlgen.Pipeline, after *ledger.Payable) *sqlgen.SliceFuture[ledger.Payable] {
		releasable := fulfillment.Releasable(payments.HeldSuborders())
		return ledger.Across(p).Payable(releasable, after, page)
	}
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
