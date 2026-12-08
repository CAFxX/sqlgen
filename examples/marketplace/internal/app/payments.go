package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
)

// Payments takes the money of orders through a provider. A payment moves on in two ways, which may
// race each other and themselves, and which are safe to repeat: a worker asks the provider and
// records the answer (Advance), and the provider notifies (Notify). Each change is one transaction
// that also does what it means for the order (queueChange), and the provider is never called inside
// one: what an unanswered call did is unknown, so nothing is concluded from it and the call is made
// again under the same idempotency key. Money goes back the same way (AdvanceRefund), and out to
// the sellers (PayOut, AdvancePayout).
type Payments struct {
	db       *platform.DB
	provider payments.Provider
	secret   func(platform.TenantID) []byte
	runPages int // MaxRunPages, which a test lowers
}

// NewPayments returns the payments of the marketplaces on db. secret is the key each marketplace's
// notifications are signed with (an empty one: the marketplace takes none).
func NewPayments(db *platform.DB, provider payments.Provider,
	secret func(platform.TenantID) []byte) *Payments {
	return &Payments{db, provider, secret, MaxRunPages}
}

// ErrUnconfirmed is the error of an answer of the provider that confirms nothing the payment can
// move on: other money than the payment's, another provider payment, or a state that makes no
// sense where the payment is (and stays). Nothing is changed; someone has to look.
var ErrUnconfirmed = errors.New("app: the provider's answer does not move the payment")

// ErrUnrecorded is the error of a refund or payout the provider says it sent and whose record
// failed: the money has moved and the marketplace's books may not show it.
var ErrUnrecorded = errors.New("app: the money was sent and recording it failed")

// paying is a payment under way: what was read of it, and who is asked.
type paying struct {
	*Payments
	tenant   platform.TenantID
	intent   payments.Intent
	goods    goods
	provider taker
}

// taker is what takes the money of one payment: the provider, or free.
type taker interface {
	Name() string
	Authorize(ctx context.Context, key string, payment platform.PublicID,
		amount orders.Money) (payments.Report, error)
	Capture(ctx context.Context, key string, payment platform.PublicID,
		amount orders.Money) (payments.Report, error)
	Void(ctx context.Context, key string, payment platform.PublicID) (payments.Report, error)
	Retrieve(ctx context.Context, payment platform.PublicID) (payments.Report, error)
}

// goods is the stock held for the order: for whom, in how many reservations.
type goods struct {
	holder       inventory.Holder
	reservations int
}

// Advance takes the payment one step further, by what its state asks: authorize it (or ask where
// the authorization stands, and give it up once its window has run out), confirm the order's stock
// to it, or capture. It returns the payment as it then is, which may be as it was (the provider has
// not decided, or a call went unanswered: an error). A final payment is returned as it is.
// Repeating it until the payment is final is all a worker does; any number of workers may do so at
// once. ErrNotFound when there is no such payment, ErrUnconfirmed when the provider's answer makes
// no sense.
func (s *Payments) Advance(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.Intent, error) {
	p, err := s.read(ctx, tenant, id)
	if err != nil {
		return payments.Intent{}, err
	}
	after, err := p.step(ctx)
	if errors.Is(err, ErrUnconfirmed) {
		// An answer can only be judged against the state it was asked in: if the payment has moved
		// meanwhile (another worker, a notification), it is no news.
		if now, rerr := s.read(ctx, tenant, id); rerr == nil &&
			now.intent.Version != p.intent.Version {
			return now.intent, nil
		}
	}
	return after, err
}

func (p paying) step(ctx context.Context) (payments.Intent, error) {
	switch p.intent.Status {
	case payments.RequiresAuthorization, payments.AuthorizationPending:
		return p.authorize(ctx)
	case payments.Authorized:
		return p.secure(ctx)
	case payments.Capturing:
		return p.capture(ctx)
	}
	return p.intent, nil
}

// read reads the payment and the stock held for its order on one snapshot.
func (s *Payments) read(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (paying, error) {
	var (
		intent payments.Reading
		items  *sqlgen.RowFuture[int64]
	)
	err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		intent = payments.In(p, tenant).Payment(id)
		items = orders.In(p, tenant).ItemCount(payments.CheckoutOf(tenant, id))
		return nil
	})
	if err != nil {
		return paying{}, err
	}
	p := paying{Payments: s, tenant: tenant, provider: s.provider}
	if p.intent, err = intent.Get(); errors.Is(err, sql.ErrNoRows) {
		return paying{}, ErrNotFound
	} else if err != nil {
		return paying{}, err
	}
	if p.intent.Amount.Minor() == 0 {
		p.provider = free{}
	}
	n, err := items.Get()
	if err != nil {
		return paying{}, err
	}
	p.goods.reservations = int(n)
	p.goods.holder, err = inventory.NewHolder(p.intent.Reference)
	return p, err
}

// key is the idempotency key of the payment's one call of a kind.
func (p paying) key(call string) string { return fmt.Sprintf("payment:%v:%s", p.intent.ID, call) }

func (p paying) authorize(ctx context.Context) (payments.Intent, error) {
	in := p.intent
	var report payments.Report
	var err error
	// Past the window nothing new is asked for: only what the provider already has counts.
	if in.Status == payments.RequiresAuthorization && !in.Overdue() {
		report, err = p.provider.Authorize(ctx, p.key("authorize"), in.ID, in.Amount)
	} else {
		report, err = p.provider.Retrieve(ctx, in.ID)
	}
	if err != nil {
		return in, err
	}
	var to payments.Status
	switch {
	case report.State == payments.StateAuthorized:
		to = payments.Authorized
	case report.State == payments.StateDeclined:
		to = payments.Declined
	case report.State == payments.StateVoided:
		to = payments.Expired
	case in.Overdue():
		return p.abandon(ctx, payments.Expired)
	case report.State == payments.StatePending && in.Status == payments.RequiresAuthorization:
		to = payments.AuthorizationPending
	case report.State == payments.StatePending:
		return in, nil
	default:
		return in, p.unconfirmed(report)
	}
	after, err := p.record(ctx, to, report)
	if in.Overdue() && errors.Is(err, ErrUnconfirmed) {
		// An answer that cannot be recorded is, past the window, given up like no answer: nothing
		// is taken on it, and the order does not hold its coupon for ever.
		return p.abandon(ctx, payments.Expired)
	}
	return after, err
}

// secure confirms the order's units to it as the capture begins, backordered ones included: from
// then on their hold does not run out. If it already has, they are no longer the order's and the
// authorization is given up instead: no money is taken for units that may be someone else's.
func (p paying) secure(ctx context.Context) (payments.Intent, error) {
	after, err := p.change(ctx, payments.Change{Payment: p.intent.ID, To: payments.Capturing,
		Amount: p.intent.Amount})
	if r, _ := inventory.AsRefusal(err); r == inventory.NothingToConfirm {
		return p.abandon(ctx, payments.Voided)
	}
	return after, err
}

func (p paying) capture(ctx context.Context) (payments.Intent, error) {
	in := p.intent
	report, err := p.provider.Capture(ctx, p.key("capture"), in.ID, in.Amount)
	if err != nil {
		return in, err
	}
	switch report.State {
	case payments.StateCaptured:
		return p.record(ctx, payments.Captured, report)
	case payments.StateDeclined, payments.StateVoided:
		return p.abandon(ctx, payments.Failed)
	}
	return in, p.unconfirmed(report)
}

// abandon gives the payment up: only once the provider confirms that nothing of it can be taken is
// the payment moved to to, which cancels the order.
func (p paying) abandon(ctx context.Context, to payments.Status) (payments.Intent, error) {
	report, err := p.provider.Void(ctx, p.key("void"), p.intent.ID)
	if err != nil {
		return p.intent, err
	}
	if report.State != payments.StateVoided {
		return p.intent, p.unconfirmed(report)
	}
	return p.record(ctx, to, report)
}

func (p paying) unconfirmed(report payments.Report) error {
	return fmt.Errorf("%w: payment %v is %s and %s says %q of %v", ErrUnconfirmed, p.intent.ID,
		p.intent.Status, p.provider.Name(), report.State, report.Amount)
}

// record moves the payment on the provider's answer, which must be about the payment's money (an
// answer that voids it is about none) and, once one is known, its provider payment.
func (p paying) record(ctx context.Context, to payments.Status,
	report payments.Report) (payments.Intent, error) {
	if report.State != payments.StateVoided && report.Amount != p.intent.Amount {
		return p.intent, p.unconfirmed(report)
	}
	c := payments.Change{Payment: p.intent.ID, To: to, Amount: p.intent.Amount,
		Provider: p.provider.Name(), ProviderPayment: report.ID}
	// An authorization given up expires whatever the provider calls the payment it voided (nothing
	// of it can be taken after that): the id recorded before does not have to agree.
	if to == payments.Expired && p.intent.ProviderPayment != "" {
		c.ProviderPayment = ""
	}
	after, err := p.change(ctx, c)
	if err == nil && after.Status.CanBecome(to) {
		// Refused although nothing moved it: the answer is about another provider payment.
		return after, p.unconfirmed(report)
	}
	return after, err
}

// change makes one change of the payment, with what it means (queueChange), in one transaction and
// one round trip, and returns the payment as it is then. A change that another worker or a
// notification made first, or made impossible, is no error: the payment says where it stands. Any
// other refusal rolls the change back and is returned.
func (p paying) change(ctx context.Context, c payments.Change) (payments.Intent, error) {
	var (
		changed *sqlgen.Try[*sqlgen.Pipeline]
		after   payments.Reading
	)
	err := p.db.Write(ctx, p.tenant, func(pl *sqlgen.Pipeline) (err error) {
		changed = pl.Try(func(pl *sqlgen.Pipeline) {
			err = queueChange(pl, p.tenant, c, p.goods)
		})
		after = payments.In(pl, p.tenant).Payment(c.Payment)
		return err
	})
	if err != nil {
		return p.intent, err
	}
	now, err := after.Get()
	if err != nil {
		return p.intent, err
	}
	return now, unlessStale(changed.Err())
}

func unlessStale(err error) error {
	if r, _ := payments.AsRefusal(err); r == payments.Stale {
		return nil
	}
	return err
}

// queueChange queues a change of a payment and what it means for the order, in the module order of
// the checkout's locks (the coupon before the stock). This is the one place that says what a state
// does:
//
//   - capturing confirms the order's reservations (g), which then do not expire;
//   - captured makes the order paid (the units leave the shelf when they ship, not here), posts
//     the money to the ledger, owed to each seller less the commission, and opens a shipment for
//     each seller to ship (Fulfillment);
//   - a payment that ends without money (declined, expired, voided, failed) cancels the order and
//     gives back its coupon and its stock, confirmed or not. (Whether a decline should rather leave
//     the buyer another attempt is a product decision: this is where it is made, with the table of
//     transitions.)
//
// The change itself is what makes all of it happen once: it leaves a state that is never entered
// again. g is read by capturing only, which notifications never ask for.
func queueChange(p *sqlgen.Pipeline, tenant platform.TenantID, c payments.Change,
	g goods) error {
	payments.In(p, tenant).Move(c)
	of := payments.CheckoutOf(tenant, c.Payment)
	switch {
	case c.To == payments.Capturing:
		_, err := inventory.In(p, tenant).Confirm(g.holder, g.reservations)
		return err
	case c.To == payments.Captured:
		orders.In(p, tenant).Conclude(of, orders.Paid)
		ledger.In(p, tenant).PostCapture(c.Payment)
		fulfillment.In(p, tenant).Open(payments.CaptureOf(tenant, c.Payment))
	case c.To.Unpaid():
		pricing.In(p, tenant).Unredeem(of)
		inventory.In(p, tenant).Release(of, inventory.EverySeller)
		orders.In(p, tenant).Conclude(of, orders.Canceled)
	}
	return nil
}

// AdvanceRefund takes a requested refund one step further: it asks the provider, which returns the
// money once under the refund's key however often it is asked, and records what it says. It
// returns the refund as it then is, which is still requested when the provider has not decided or
// the call went unanswered (an error). A refund that ended is returned as it is. Repeating it until
// the refund ends is all a worker does; any number of workers may do so at once. ErrNotFound when
// there is no such refund, ErrUnconfirmed when the provider's answer is not about this money,
// ErrUnrecorded when the provider returned it and recording that failed.
func (s *Payments) AdvanceRefund(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.Refund, error) {
	var reading payments.RefundReading
	if err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = payments.In(p, tenant).Refund(id)
		return nil
	}); err != nil {
		return payments.Refund{}, err
	}
	r, err := reading.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return payments.Refund{}, ErrNotFound
	}
	if err != nil || r.Status != payments.RefundRequested {
		return r, err
	}
	report, err := s.provider.Refund(ctx, fmt.Sprintf("refund:%v", r.ID), r.Payment, r.Amount)
	if err != nil {
		return r, err
	}
	if report.Amount == r.Amount {
		switch report.State {
		case payments.StateRefunded:
			after, err := s.endRefund(ctx, tenant, r, payments.RefundDone)
			if err != nil {
				err = fmt.Errorf("%w: refund %v: %w", ErrUnrecorded, r.ID, err)
			}
			return after, err
		case payments.StateDeclined:
			return s.endRefund(ctx, tenant, r, payments.RefundDeclined)
		case payments.StatePending:
			return r, nil
		}
	}
	return r, fmt.Errorf("%w: refund %v of %v is requested and %s says %q of %v", ErrUnconfirmed,
		r.ID, r.Amount, s.provider.Name(), report.State, report.Amount)
}

// endRefund records the provider's word on the refund, with what it means, in one transaction and
// one round trip: money returned is posted to the ledger and told in the order's history. A refund
// that another worker ended first is returned as it is.
func (s *Payments) endRefund(ctx context.Context, tenant platform.TenantID, r payments.Refund,
	to payments.RefundStatus) (payments.Refund, error) {
	var (
		ended *sqlgen.Try[*sqlgen.Pipeline]
		after payments.RefundReading
	)
	if err := s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		ended = p.Try(func(p *sqlgen.Pipeline) {
			payments.In(p, tenant).EndRefund(r.ID, to)
			if to == payments.RefundDone {
				ledger.In(p, tenant).PostRefund(r.ID)
				orders.In(p, tenant).Record(r.Suborder, orders.Refunded)
			}
		})
		after = payments.In(p, tenant).Refund(r.ID)
		return nil
	}); err != nil {
		return r, err
	}
	now, err := after.Get()
	if err != nil {
		return r, err
	}
	return now, unlessStale(ended.Err())
}

// Payment is where the buyer's payment stands, in one round trip: ErrNotFound for another buyer's
// or another marketplace's, as for one that does not exist.
func (a *App) Payment(ctx context.Context, tenant platform.TenantID, buyer int64,
	id platform.PublicID) (payments.Intent, error) {
	var reading payments.Reading
	if err := a.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = payments.In(p, tenant).PaymentAmong(id, orders.OfBuyer(tenant, buyer))
		return nil
	}); err != nil {
		return payments.Intent{}, err
	}
	in, err := reading.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return payments.Intent{}, ErrNotFound
	}
	return in, err
}

// Notify handles one delivery of a provider's notification, in one transaction and one round trip:
// it verifies the signature (payments.ErrSignature, payments.ErrNotification: nothing is stored),
// records the event once, and applies the change it asks for if the payment can still take it, with
// what that means for the order. The delivery says what came of it; every outcome, a repeat and a
// rejection included, is a delivery handled (an error is for the provider to deliver again).
//
// A notification changes the payment without asking the provider: its signature is its authority.
func (s *Payments) Notify(ctx context.Context, tenant platform.TenantID, body []byte,
	signature string) (payments.Delivery, error) {
	n, err := payments.ParseNotification(s.secret(tenant), body, signature)
	if err != nil {
		return payments.Delivery{}, err
	}
	name := s.provider.Name()
	var (
		received, changed *sqlgen.Try[*sqlgen.Pipeline]
		came              payments.DeliveryReading
	)
	err = s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) (err error) {
		received = p.Try(func(p *sqlgen.Pipeline) {
			payments.In(p, tenant).Receive(name, n)
			changed = p.Try(func(p *sqlgen.Pipeline) {
				err = queueChange(p, tenant, n.Change(name), goods{})
			})
			payments.In(p, tenant).Classify(name, n)
		})
		came = payments.In(p, tenant).Delivery(name, n)
		return err
	})
	if err != nil {
		return payments.Delivery{}, err
	}
	duplicate := false
	if err := received.Err(); err != nil {
		if r, _ := payments.AsRefusal(err); r != payments.Duplicate {
			return payments.Delivery{}, err
		}
		duplicate = true
	} else if err := unlessStale(changed.Err()); err != nil {
		return payments.Delivery{}, err
	}
	d, err := came.Get()
	d.Duplicate = duplicate
	return d, err
}

// free is the provider of an order that costs nothing: its payment passes the same states, and
// there is no money anyone could hold or take.
type free struct{}

func (free) Name() string { return "free" }

func (free) Authorize(_ context.Context, _ string, payment platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return payments.Report{State: payments.StateAuthorized, ID: payment.String(),
		Amount: amount}, nil
}

func (free) Capture(_ context.Context, _ string, payment platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return payments.Report{State: payments.StateCaptured, ID: payment.String(),
		Amount: amount}, nil
}

func (free) Void(context.Context, string, platform.PublicID) (payments.Report, error) {
	return payments.Report{State: payments.StateVoided}, nil
}

func (free) Retrieve(context.Context, platform.PublicID) (payments.Report, error) {
	return payments.Report{State: payments.StateNone}, nil
}
