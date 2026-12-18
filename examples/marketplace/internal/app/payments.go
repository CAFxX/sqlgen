package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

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
// records the answer (Attempt), and the provider notifies (Notify). Either way the answer
// goes to the database once, in one transaction and one round trip that locks the payment, decides
// in SQL what the answer means where the payment stands now (payments.Seen), and makes the move
// that follows with what it means for the order (settle). The provider is never called inside a
// transaction: what an unanswered call did is unknown, so nothing is concluded from it and the call
// is made again under the same idempotency key. Money goes back the same way (AttemptRefund), and
// out to the sellers (PayOut, AttemptPayout).
type Payments struct {
	db       *platform.DB
	provider payments.Provider
	secret   func(platform.TenantID) []byte
	items    payments.ItemKey
	runPages int           // MaxRunPages, which a test lowers
	lockWait time.Duration // RunLockWait, which a test changes
}

// NewPayments returns the payments of the marketplaces on db. secret is the key each marketplace's
// notifications are signed with (an empty one: the marketplace takes none), items the key work
// items are sealed with, without which it panics (payments.ItemKey.IsZero).
func NewPayments(db *platform.DB, provider payments.Provider,
	secret func(platform.TenantID) []byte, items payments.ItemKey) *Payments {
	if items.IsZero() {
		panic("app: NewPayments without the key of the work items")
	}
	return &Payments{db, provider, secret, items, MaxRunPages, RunLockWait}
}

// ErrUnconfirmed is the error of an answer of the provider that confirms nothing the payment can
// move on: other money than the payment's, another provider payment, or a state that makes no
// sense where the payment is (and stays). Nothing is changed; someone has to look.
var ErrUnconfirmed = errors.New("app: the provider's answer does not move the payment")

// ErrUnrecorded is the error of a refund or payout the provider says it sent and whose record
// failed: the money has moved and the marketplace's books may not show it.
var ErrUnrecorded = errors.New("app: the money was sent and recording it failed")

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

// Begin is the first work item of a payment's workflow, which is told the payment's id alone: the
// payment as read in the tenant's scope, sealed for Attempt. It asks the provider nothing.
// ErrNotFound when the tenant has no such payment.
func (s *Payments) Begin(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.WorkItem, error) {
	in, err := s.read(ctx, tenant, id)
	if err != nil {
		return payments.WorkItem{}, err
	}
	return s.items.Seal(payments.ItemOf(tenant, in, time.Now()))
}

// read reads the payment in the tenant's scope: ErrNotFound when it has none of that id.
func (s *Payments) read(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.Intent, error) {
	var reading payments.Reading
	if err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = payments.In(p, tenant).Payment(id)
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

// Attempt takes the payment a work item is about one step further, by what the item says its state
// asks, without reading it first: authorize it (or ask where the authorization stands, and give it
// up once its window has run out), confirm the order's stock to it, or capture. The database judges
// the answer against the payment as it is now: an item the payment has moved past since is
// replaced by the payment's own at once (once), as nothing the answer said can be recorded. It
// returns the work item of the next attempt, the same one when nothing was recorded (the provider
// has not decided, or a call went unanswered: an error). An item with nothing to ask is returned as
// it is. Repeating it with the item it returns until there is nothing to ask is all a worker does;
// any number of workers may do so at once. payments.ErrForged, before anything is asked, for an
// item this application did not seal (Begin and Attempt seal every item they return), ErrNotFound
// when there is no such payment, ErrUnconfirmed when the provider's answer makes no sense.
func (s *Payments) Attempt(ctx context.Context,
	item payments.WorkItem) (payments.WorkItem, error) {
	if err := s.items.Verify(item); err != nil {
		return item, err
	}
	return s.attempts(ctx, item)
}

// attempts is Attempt of an item known to be sealed.
func (s *Payments) attempts(ctx context.Context,
	item payments.WorkItem) (payments.WorkItem, error) {
	for range 2 {
		if item.Call == payments.CallNone {
			return item, nil
		}
		after, v, err := s.attempt(ctx, item)
		if after.Version == 0 {
			return item, err
		}
		next, sealErr := s.items.Seal(payments.ItemOf(item.Tenant, after, time.Now()))
		if sealErr != nil { // not with the key the item was sealed or verified with
			return item, sealErr
		}
		if err != nil || v != stale {
			return next, err
		}
		item = next
	}
	return item, nil
}

// attempt makes the item's call and records the answer; when the database decides that the payment
// is to be given up, it voids it and records that answer too. It returns the payment as the last
// record left it (the zero Intent when nothing was recorded), and what the answer meant.
func (s *Payments) attempt(ctx context.Context,
	item payments.WorkItem) (payments.Intent, verdict, error) {
	amount, err := item.Amount()
	if err != nil {
		return payments.Intent{}, unconfirmed, err
	}
	var t taker = s.provider
	if amount.Minor() == 0 { // the database confirms the amount: an item cannot make it free
		t = free{}
	}
	answer := payments.Answer{Call: item.CallAt(time.Now()), Provider: t.Name(), Asked: item.Seq}
	if answer.Report, err = ask(ctx, t, answer.Call, item.Payment, amount); err != nil {
		return payments.Intent{}, unconfirmed, err
	}
	after, v, err := s.apply(ctx, item, answer)
	if err == nil && v == givenUp {
		answer.Call = payments.CallVoid
		if answer.Report, err = t.Void(ctx, key(item.Payment, answer.Call),
			item.Payment); err != nil {
			return after, v, err
		}
		after, v, err = s.apply(ctx, item, answer)
	}
	if err == nil && v == unconfirmed {
		err = fmt.Errorf("%w: payment %v is %s and %s says %q of %v to %s", ErrUnconfirmed,
			item.Payment, after.Status, t.Name(), answer.Report.State, answer.Report.Amount,
			answer.Call)
	}
	return after, v, err
}

// key is the idempotency key of the payment's one call of a kind.
func key(payment platform.PublicID, call payments.Call) string {
	return fmt.Sprintf("payment:%v:%s", payment, call)
}

// ask makes the call (secure asks nothing).
func ask(ctx context.Context, t taker, call payments.Call, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	switch call {
	case payments.CallAuthorize:
		return t.Authorize(ctx, key(id, call), id, amount)
	case payments.CallRetrieve:
		return t.Retrieve(ctx, id)
	case payments.CallCapture:
		return t.Capture(ctx, key(id, call), id, amount)
	case payments.CallSecure:
		return payments.Report{}, nil
	}
	return payments.Report{}, fmt.Errorf("app: payment %v: nothing asks %q", id, call)
}

// verdict is what the database decided an answer means.
type verdict int

const (
	unconfirmed verdict = iota // it confirms nothing: an error
	moved                      // the payment moved
	stale                      // the payment moved since the call was asked: no news
	noNews                     // the provider has not decided
	givenUp                    // the payment is to be voided
)

// apply records the answer to the item's call in one transaction and one round trip, and returns
// the payment as it then is and what the answer meant.
func (s *Payments) apply(ctx context.Context, item payments.WorkItem,
	a payments.Answer) (payments.Intent, verdict, error) {
	var (
		decided settling
		after   payments.Reading
	)
	if err := s.db.Write(ctx, item.Tenant, func(p *sqlgen.Pipeline) error {
		ops := payments.In(p, item.Tenant)
		decided = settle(p, item.Tenant, ops.Observe(item.Payment, a))
		after = ops.Payment(item.Payment)
		return nil
	}); err != nil {
		return payments.Intent{}, unconfirmed, err
	}
	in, err := after.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return payments.Intent{}, unconfirmed, ErrNotFound
	} else if err != nil {
		return payments.Intent{}, unconfirmed, err
	}
	v, err := decided.verdict()
	return in, v, err
}

// arms are the outcomes of an answer, in the order the database tries their conditions (each one
// means "and none of those above"; see Observe in payments/sqlgen.yaml), with the move each makes,
// if any. No condition holding is unconfirmed.
var arms = [...]struct {
	holds   func(payments.Seen) sqlgen.PipelineCond
	to      payments.Status
	verdict verdict
}{
	{payments.Seen.Stale, "", stale},
	{payments.Seen.Authorizes, payments.Authorized, moved},
	{payments.Seen.Declines, payments.Declined, moved},
	{payments.Seen.Expires, payments.Expired, moved},
	{payments.Seen.Pends, payments.AuthorizationPending, moved},
	{payments.Seen.Captures, payments.Captured, moved},
	{payments.Seen.Fails, payments.Failed, moved},
	{payments.Seen.Voids, payments.Voided, moved},
	{payments.Seen.Secures, payments.Capturing, moved},
	{payments.Seen.GivesUp, "", givenUp},
	{payments.Seen.Waits, "", noNews},
}

// settling is the outcome of an answer, as the pipeline that settles it decides it.
type settling struct {
	chain *sqlgen.IfChain[*sqlgen.Pipeline]        // which arm's condition holds (no operations)
	moves [len(arms)]*sqlgen.Try[*sqlgen.Pipeline] // each move, in its block
	// refused holds, after the moves, when the arm's move was undone by what it means for the
	// order: a refusal of a module (verdict says which).
	refused sqlgen.PipelineCond
}

// errOtherArm undoes the block of a move whose arm is not the answer's.
var errOtherArm = errors.New("app: the answer means another move")

// settle queues every outcome of the answer the payment was seen with: the arm whose condition
// holds makes its move with what it means for the order (queueChange), and the block of every
// other move undoes itself. (A move is a block rather than an If arm because its statements
// write in data-modifying CTEs, which no gate can hold back on the single-round-trip path.) The
// capture begins in its block too: when the order's stock is no longer held for it, nothing of it
// stays, and the payment is to be given up instead.
func settle(p *sqlgen.Pipeline, tenant platform.TenantID, seen payments.Observation) settling {
	var s settling
	s.chain = p.If(arms[0].holds(seen.Seen), nil)
	for _, a := range arms[1:] {
		s.chain = s.chain.ElseIf(a.holds(seen.Seen), nil)
	}
	earlier := arms[0].holds(seen.Seen)
	var refusals []sqlgen.PipelineCond
	for i, a := range arms[1:] {
		holds := a.holds(seen.Seen)
		if a.to != "" {
			taken := holds.And(earlier.Not())
			s.moves[i+1] = move(p, tenant, taken, a.to, seen)
			refusals = append(refusals, taken.And(s.moves[i+1].RolledBack()))
		}
		earlier = earlier.Or(holds)
	}
	s.refused = refusals[0]
	for _, r := range refusals[1:] {
		s.refused = s.refused.Or(r)
	}
	return s
}

// move queues the block of the move of the observed payment to the state, which undoes itself
// unless taken.
func move(p *sqlgen.Pipeline, tenant platform.TenantID, taken sqlgen.PipelineCond,
	to payments.Status, seen payments.Observation) *sqlgen.Try[*sqlgen.Pipeline] {
	return only(p, taken, func(p *sqlgen.Pipeline) { queueChange(p, tenant, seen, to) })
}

// verdict is what the run of the pipeline decided.
func (s settling) verdict() (verdict, error) {
	for i, a := range arms {
		if !s.chain.Taken(i) {
			continue
		}
		if a.to == "" {
			return a.verdict, nil
		}
		err := s.moves[i].Err()
		switch r, _ := inventory.AsRefusal(err); {
		case err == nil:
			return a.verdict, nil
		case a.to == payments.Capturing && r == inventory.NothingToConfirm:
			return givenUp, nil
		}
		return unconfirmed, fmt.Errorf("app: the move to %s: %w", a.to, err)
	}
	return unconfirmed, nil
}

// refusal is the error of the move that was taken and refused (settling.refused held), which a
// block around the moves that was rolled back keeps: every other move undid itself as another
// arm's.
func (s settling) refusal() error {
	for i, m := range s.moves {
		if m == nil {
			continue
		}
		if err := m.Err(); err != nil && !errors.Is(err, errOtherArm) {
			return fmt.Errorf("app: the move to %s: %w", arms[i].to, err)
		}
	}
	return fmt.Errorf("%w, and no move says why", errRefused)
}

// queueChange queues the move of the observed payment to the state and what it means for the
// order, in the module order of the checkout's locks (the coupon before the stock). This is the one
// place that says what a state does:
//
//   - capturing confirms the order's reservations, as many as it has items (counted in the
//     pipeline), which then do not expire;
//   - captured makes the order paid (the units leave the shelf when they ship, not here), posts
//     the money to the ledger, owed to each seller less the commission, and opens a shipment for
//     each seller to ship (Fulfillment);
//   - a payment that ends without money (declined, expired, voided, failed) cancels the order and
//     gives back its coupon and its stock, confirmed or not. (Whether a decline should rather leave
//     the buyer another attempt is a product decision: this is where it is made, with the table of
//     transitions.)
//
// The change itself is what makes all of it happen once: it leaves a state that is never entered
// again.
func queueChange(p *sqlgen.Pipeline, tenant platform.TenantID, seen payments.Observation,
	to payments.Status) {
	payments.In(p, tenant).Move(seen, to)
	id := seen.Payment()
	of := payments.CheckoutOf(tenant, id)
	switch {
	case to == payments.Capturing:
		items := orders.In(p, tenant).ItemCount(of)
		inventory.In(p, tenant).Confirm(of, items.Arg())
	case to == payments.Captured:
		orders.In(p, tenant).Conclude(of, orders.Paid)
		ledger.In(p, tenant).PostCapture(id)
		fulfillment.In(p, tenant).Open(payments.CaptureOf(tenant, id))
	case to.Unpaid():
		pricing.In(p, tenant).Unredeem(of)
		inventory.In(p, tenant).Release(of, inventory.EverySeller)
		orders.In(p, tenant).Conclude(of, orders.Canceled)
	}
}

// BeginRefund is the first work item of a refund's workflow, which is told the refund's id
// alone: the refund as read in the tenant's scope, sealed for AttemptRefund, and where it stands
// (nothing is asked of an ended one). It asks the provider nothing. ErrNotFound when the tenant has
// no such refund.
func (s *Payments) BeginRefund(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.RefundItem, payments.RefundStatus, error) {
	var reading payments.RefundReading
	if err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = payments.In(p, tenant).Refund(id)
		return nil
	}); err != nil {
		return payments.RefundItem{}, "", err
	}
	r, err := reading.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return payments.RefundItem{}, "", ErrNotFound
	} else if err != nil {
		return payments.RefundItem{}, "", err
	}
	item, err := s.items.SealRefund(payments.RefundItemOf(tenant, r))
	return item, r.Status, err
}

// AttemptRefund takes the refund a work item is about one step further, without reading it first:
// it asks the provider to return the money (once under the refund's key, however often it is
// asked) and records the answer in one transaction and one round trip, in which the database
// decides what the answer means where the refund stands now (payments.RefundSeen): returned, which
// posts it to the ledger and tells the order's history; declined; not decided yet; or no news, as
// another attempt ended the refund first. It returns the refund's state after it: still requested
// when the provider has not decided or the call went unanswered (an error). Repeating it with the
// same item until the refund ends is all a worker does; any number of workers may do so at once.
// payments.ErrForged, before anything is asked, for an item this application did not seal
// (BeginRefund); ErrNotFound when there is no such refund; ErrUnconfirmed when the answer is not
// about this money; ErrUnrecorded when the provider returned it and recording that failed.
func (s *Payments) AttemptRefund(ctx context.Context,
	item payments.RefundItem) (payments.RefundStatus, error) {
	if err := s.items.VerifyRefund(item); err != nil {
		return "", err
	}
	amount, err := item.Amount()
	if err != nil {
		return "", err
	}
	report, err := s.provider.Refund(ctx, fmt.Sprintf("refund:%v", item.Refund), item.Payment,
		amount)
	if err != nil {
		return payments.RefundRequested, err
	}
	tenant, id := item.Tenant, item.Refund
	var (
		seen payments.RefundObservation
		e    ending
	)
	err = s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		seen = payments.In(p, tenant).ObserveRefund(id, report)
		e = end(p, seen.Ended(), seen.Returns(), seen.Declines(), seen.Waits(),
			func(p *sqlgen.Pipeline) {
				payments.In(p, tenant).EndRefund(id, payments.RefundDone)
				ledger.In(p, tenant).PostRefund(id)
				orders.In(p, tenant).Record(payments.RefundedOf(tenant, id), orders.Refunded)
			}, func(p *sqlgen.Pipeline) {
				payments.In(p, tenant).EndRefund(id, payments.RefundDeclined)
			})
		return nil
	})
	returned := report.State == payments.StateRefunded && report.Amount == amount
	status, err := refundEnds.after(e, err, returned, seen.Status)
	switch {
	case errors.Is(err, ErrUnconfirmed):
		err = fmt.Errorf("%w: refund %v of %v is %s and %s says %q of %v", err, id, amount,
			status, s.provider.Name(), report.State, report.Amount)
	case err != nil:
		err = fmt.Errorf("app: refund %v: %w", id, err)
	}
	return status, err
}

// ending is what the database decided the provider's answer about a refund or a payout means: the
// answer is locked beside it (payments.Ops.ObserveRefund, ledger.Ops.ObservePayout), and the
// conditions of that lock, no two of which hold, pick one of its ends or none. Each end is a block
// that undoes itself unless its condition holds, as settle's moves are, and for the same reason.
type ending struct {
	chain         *sqlgen.IfChain[*sqlgen.Pipeline] // ended before, sends, refuses, waits
	sent, refused *sqlgen.Try[*sqlgen.Pipeline]
}

// end queues both ends of the refund or payout the answer is about: send records that the money
// went, refuse that it did not.
func end(p *sqlgen.Pipeline, ended, sends, refuses, waits sqlgen.PipelineCond,
	send, refuse func(*sqlgen.Pipeline)) ending {
	return ending{chain: p.If(ended, nil).ElseIf(sends, nil).ElseIf(refuses, nil).
		ElseIf(waits, nil), sent: only(p, sends, send), refused: only(p, refuses, refuse)}
}

// only queues the block of then, which undoes itself unless the condition holds.
func only(p *sqlgen.Pipeline, holds sqlgen.PipelineCond,
	then func(*sqlgen.Pipeline)) *sqlgen.Try[*sqlgen.Pipeline] {
	return p.Try(func(p *sqlgen.Pipeline) {
		p.If(holds.Not(), func(p *sqlgen.Pipeline) { p.Abort(errOtherArm) })
		then(p)
	})
}

// ends are the states of a refund or a payout: requested until the provider's word ends it, as
// sent or refused.
type ends[S ~string] struct{ requested, sent, refused S }

var (
	refundEnds = ends[payments.RefundStatus]{payments.RefundRequested, payments.RefundDone,
		payments.RefundDeclined}
	payoutEnds = ends[ledger.PayoutStatus]{ledger.PayoutRequested, ledger.PayoutPaid,
		ledger.PayoutFailed}
)

// after is the state of the refund or payout after the pipeline that recorded the provider's
// answer ran, with err, as the database decided (e); seen reads its state under the lock, before
// the end. sent says that the provider sent the money asked for, which is all there is to know when
// the pipeline failed: ErrUnrecorded, as when the end it decided on failed. ErrNotFound when there
// is no such refund or payout, ErrUnconfirmed when the answer confirms nothing (of an ended one:
// an answer that disagrees with how it ended, such as money sent of one recorded refused).
func (n ends[S]) after(e ending, err error, sent bool, seen func() (S, error)) (S, error) {
	if err != nil {
		if sent {
			err = fmt.Errorf("%w: %w", ErrUnrecorded, err)
		}
		return n.requested, err
	}
	before, err := seen()
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	} else if err != nil {
		return "", err
	}
	switch {
	case e.chain.Taken(0): // ended by another attempt: no news
		return before, nil
	case e.chain.Taken(1):
		if err := e.sent.Err(); err != nil {
			return n.requested, fmt.Errorf("%w: %w", ErrUnrecorded, err)
		}
		return n.sent, nil
	case e.chain.Taken(2):
		if err := e.refused.Err(); err != nil {
			return n.requested, err
		}
		return n.refused, nil
	case e.chain.Taken(3):
		return n.requested, nil
	}
	return before, ErrUnconfirmed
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

// errRefused undoes the record of a notification whose move was refused by what it means for the
// order (settling.refused).
var errRefused = errors.New("app: the move the notification asks for was refused")

// Notify handles one delivery of a provider's notification, in one transaction and one round trip:
// it verifies the signature (payments.ErrSignature, payments.ErrNotification: nothing is stored),
// records the event once, settles it as an answer of the provider (settle): the move it asks for,
// if the payment can still take it, with what that means for the order, and wakes the payment's
// workflow when it moved the payment (payments.Ops.Wake: a payment without one is not woken, and
// is still moved). The delivery says what came of it; every outcome, a repeat and a rejection
// included, is a delivery handled. An error is for the provider to deliver again: a move refused
// by what it means for the order (a module's refusal) leaves no record of the notification, so
// that a redelivery tries the move again.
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
		received *sqlgen.Try[*sqlgen.Pipeline]
		settled  settling
		came     payments.DeliveryReading
	)
	err = s.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		received = p.Try(func(p *sqlgen.Pipeline) {
			ops := payments.In(p, tenant)
			ops.Receive(name, n)
			settled = settle(p, tenant, ops.ObserveNotification(name, n))
			p.If(settled.refused, func(p *sqlgen.Pipeline) { p.Abort(errRefused) })
			ops.Classify(name, n)
			ops.Wake(name, n)
		})
		came = payments.In(p, tenant).Delivery(name, n)
		return nil
	})
	if err != nil {
		return payments.Delivery{}, err
	}
	err = received.Err()
	switch r, _ := payments.AsRefusal(err); {
	case err == nil:
		return came.Get()
	case r == payments.Duplicate:
		d, err := came.Get()
		d.Duplicate = true
		return d, err
	case errors.Is(err, errRefused): // the database found the move refused (settling.refused)
		return payments.Delivery{}, settled.refusal()
	default:
		return payments.Delivery{}, err
	}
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
