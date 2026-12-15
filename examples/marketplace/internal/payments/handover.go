package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// The hand-over of a payment to the durable workflow that takes it (internal/payflow): the contract
// between the checkout, which enqueues it (Ops.HandOver), and the worker, which runs it. Workflows
// outlive deployments: a change of any of this, or of the workflow's steps, must still serve the
// ones already enqueued (a new WorkflowName for an incompatible one). The steps of v2 make every
// move due at once, where those of the first made one: neither can replay what the other recorded,
// so a workflow of the first name is no longer run, and reconciliation hands its payment back to a
// workflow of this one (Ops.HandBack).
const (
	WorkflowName = "marketplace.payment.v2"
	QueueName    = "payments"
	// Topic is where a workflow is told that its payment moved.
	Topic = "payment"
)

// WorkflowInput is all a payment's workflow is told: whose payment and which. The workflow's first
// step reads the rest in the tenant's scope (app.Payments.Begin); each attempt then leaves the
// work item of the next (WorkItem), and each step that of the next step.
type WorkflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Payment platform.PublicID `json:"payment"`
}

// WorkItem is the result of each attempt at a payment, which its workflow keeps for the next: what
// the next attempt asks, and all it needs to ask it without reading the payment first. ItemOf makes
// it from the payment as read, and ItemKey seals it.
//
// DBOS's tables have no row-level security, and the application's role may write them: the item is
// sealed (ItemKey), so that what an attempt asks the provider is what the database said, and an
// item from anywhere else asks nothing. Its amount goes there (the price of asking the provider
// without a read); nothing about the buyer or the order does. A work item may be old by the time it
// is used (a wait, a recovery, a notification meanwhile): the database judges every answer against
// the payment as it is then (Seen.Stale), and only the choice between authorizing and retrieving
// depends on the time that passed (CallAt).
type WorkItem struct {
	Version     int               `json:"v"` // WorkItemVersion
	Tenant      platform.TenantID `json:"tenant"`
	Payment     platform.PublicID `json:"payment"`
	Seq         int               `json:"seq"` // the payment's version (Intent.Version)
	Status      Status            `json:"status"`
	Call        Call              `json:"call"`
	AmountMinor int64             `json:"amount_minor"`
	Currency    string            `json:"currency"`
	// LeftUs is what remained of the payment window at At, by the database's clock, in
	// microseconds; At is when, by the clock of the process that read it.
	LeftUs int64     `json:"left_us"`
	At     time.Time `json:"at"`
	// Key is the version of the ItemKey that sealed the item, Seal its HMAC-SHA256 of the rest.
	Key  int    `json:"key"`
	Seal []byte `json:"seal"`
}

// ItemOf is the work item of the payment as read at now, not sealed.
func ItemOf(tenant platform.TenantID, in Intent, now time.Time) WorkItem {
	return WorkItem{Version: WorkItemVersion, Tenant: tenant, Payment: in.ID,
		Seq: in.Version, Status: in.Status, Call: in.Next, AmountMinor: in.Amount.Minor(),
		Currency: in.Amount.Currency(), LeftUs: in.Left.Microseconds(), At: now}
}

// ErrForged is the error of a work item this application did not seal with its key: nothing it
// says is asked of the provider.
var ErrForged = errors.New("payments: the work item is not sealed by this application")

// ItemKey seals work items: the secret is the application's (its configuration), which nothing
// the database's roles can read derives. One key at a time; its version is in every item it seals,
// so that a new one makes the items of the old one refused (their workflows end in error, and
// reconciliation hands the payments back to new workflows). It prints as ItemKey(redacted).
//
// A sealed item can be replayed: what it asks is asked again, under the payment's idempotency key,
// so the provider must keep its keys for longer than an item can be replayed (the life of the
// workflow, at most payflow.Config.Attempts waits, and of those reconciliation hands the payment
// back to), for a replay to repeat an answer and not make a new call.
type ItemKey struct {
	version int
	secret  *[]byte // behind a pointer, so that printing what holds the key prints none of it
}

// MinItemSecret is the least secret an ItemKey takes, in bytes.
const MinItemSecret = 32

// NewItemKey is the key of that version (at least 1) with that secret.
func NewItemKey(version int, secret []byte) (ItemKey, error) {
	if version < 1 || len(secret) < MinItemSecret {
		return ItemKey{}, fmt.Errorf("payments: an item key of version %d and %d bytes, want a "+
			"version of at least 1 and at least %d bytes", version, len(secret), MinItemSecret)
	}
	secret = slices.Clone(secret)
	return ItemKey{version, &secret}, nil
}

// IsZero says whether this is the zero key, which seals nothing and verifies nothing.
func (k ItemKey) IsZero() bool { return k.secret == nil }

// String, GoString and LogValue print none of the key.
func (k ItemKey) String() string       { return "ItemKey(redacted)" }
func (k ItemKey) GoString() string     { return k.String() }
func (k ItemKey) LogValue() slog.Value { return slog.StringValue(k.String()) }

// ErrNoItemKey is the error of sealing with the zero ItemKey.
var ErrNoItemKey = errors.New("payments: no key to seal work items with")

// Seal is the item sealed with the key, or ErrNoItemKey with the zero key.
func (k ItemKey) Seal(w WorkItem) (WorkItem, error) {
	if k.IsZero() {
		return WorkItem{}, ErrNoItemKey
	}
	w.Key = k.version
	w.Seal = k.mac(w.fields())
	return w, nil
}

// Verify is nil for an item the key sealed, as it was sealed, and ErrForged for any other.
func (k ItemKey) Verify(w WorkItem) error {
	if !k.sealed(w.Version, w.Key, w.Seal, w.fields()) {
		return fmt.Errorf("%w: item of payment %v of tenant %d, key %d", ErrForged, w.Payment,
			w.Tenant, w.Key)
	}
	return nil
}

// SealRefund is Seal of the work item of a refund.
func (k ItemKey) SealRefund(r RefundItem) (RefundItem, error) {
	if k.IsZero() {
		return RefundItem{}, ErrNoItemKey
	}
	r.Key = k.version
	r.Seal = k.mac(r.fields())
	return r, nil
}

// VerifyRefund is Verify of the work item of a refund.
func (k ItemKey) VerifyRefund(r RefundItem) error {
	if !k.sealed(r.Version, r.Key, r.Seal, r.fields()) {
		return fmt.Errorf("%w: item of refund %v of tenant %d, key %d", ErrForged, r.Refund,
			r.Tenant, r.Key)
	}
	return nil
}

// SealPayout is Seal of the work item of a payout.
func (k ItemKey) SealPayout(p PayoutItem) (PayoutItem, error) {
	if k.IsZero() {
		return PayoutItem{}, ErrNoItemKey
	}
	p.Key = k.version
	p.Seal = k.mac(p.fields())
	return p, nil
}

// VerifyPayout is Verify of the work item of a payout.
func (k ItemKey) VerifyPayout(p PayoutItem) error {
	if !k.sealed(p.Version, p.Key, p.Seal, p.fields()) {
		return fmt.Errorf("%w: item of payout %v of tenant %d, key %d", ErrForged, p.Payout,
			p.Tenant, p.Key)
	}
	return nil
}

// sealed reports that the key sealed the item of those fields, of that version, key and seal.
func (k ItemKey) sealed(version, key int, seal []byte, fields []any) bool {
	return !k.IsZero() && key == k.version && version == WorkItemVersion &&
		hmac.Equal(seal, k.mac(fields))
}

// mac is the HMAC-SHA256 of the fields of an item (all of them but its seal), in a fixed order: a
// JSON array, which leaves no two items the same text. Those of a refund's and a payout's begin
// with the kind of item, and a payment's with its version (a number), so that no item verifies as
// one of another kind.
func (k ItemKey) mac(fields []any) []byte {
	text, err := json.Marshal(fields)
	if err != nil {
		panic(err) // of fields that all marshal
	}
	h := hmac.New(sha256.New, *k.secret)
	h.Write(text)
	return h.Sum(nil)
}

func (w WorkItem) fields() []any {
	return []any{w.Version, w.Key, w.Tenant, w.Payment, w.Seq, w.Status, w.Call, w.AmountMinor,
		w.Currency, w.LeftUs, w.At.UnixNano()}
}

// Amount is the payment's money, or an error for an item that carries none a payment can have.
func (w WorkItem) Amount() (orders.Money, error) {
	return itemAmount(w.AmountMinor, w.Currency, "payment", w.Payment)
}

// itemAmount is the money of an item, or an error for an item that carries none.
func itemAmount(minor int64, currency, of string, id platform.PublicID) (orders.Money, error) {
	m, err := orders.NewMoney(minor, currency)
	if err != nil {
		return orders.Money{}, fmt.Errorf("payments: the work item of %s %v: %w", of, id, err)
	}
	return m, nil
}

// Left is what remains of the payment window at now, as the item measured it.
func (w WorkItem) Left(now time.Time) time.Duration {
	return time.Duration(w.LeftUs)*time.Microsecond - now.Sub(w.At)
}

// CallAt is the call to make at now: the item's, except that past the window nothing new is asked
// for, only what the provider already has counts (retrieve, not authorize). What is left is what
// the database said remained less the time since At, so that it compares the clock of the process
// that read the payment with that of the one now (the same process, or another that took the
// workflow over). A difference between them only changes which question is asked near the end of
// the window: the database judges the answer by its own clock (Seen), so an authorization asked for
// after the window is given up, and a retrieve before it moves nothing.
func (w WorkItem) CallAt(now time.Time) Call {
	if w.Call == CallAuthorize && w.Left(now) <= 0 {
		return CallRetrieve
	}
	return w.Call
}

// RefundWorkflowName is the workflow of a refund, on the same queue: Ops.OpenRefund enqueues it.
const RefundWorkflowName = "marketplace.refund"

// RefundItem is the work item of a refund's workflow: all its attempts ask the provider (to return
// the refund's money of the payment, once under the refund's key however often it is asked),
// without reading the refund first. The workflow's first step reads it (app.Payments.BeginRefund);
// it is sealed and judged as a payment's WorkItem is, for the same reasons, and nothing about the
// buyer or the order goes in it. As a payment's, it may be replayed after the refund ended, so
// the provider must answer a repeat under the refund's key as it answered first for as long.
type RefundItem struct {
	Version     int               `json:"v"` // WorkItemVersion
	Tenant      platform.TenantID `json:"tenant"`
	Refund      platform.PublicID `json:"refund"`
	Payment     platform.PublicID `json:"payment"` // whose money goes back
	AmountMinor int64             `json:"amount_minor"`
	Currency    string            `json:"currency"`
	Key         int               `json:"key"`
	Seal        []byte            `json:"seal"`
}

// RefundItemOf is the work item of the refund as read, not sealed.
func RefundItemOf(tenant platform.TenantID, r Refund) RefundItem {
	return RefundItem{Version: WorkItemVersion, Tenant: tenant, Refund: r.ID, Payment: r.Payment,
		AmountMinor: r.Amount.Minor(), Currency: r.Amount.Currency()}
}

func (r RefundItem) fields() []any {
	return []any{"refund", r.Version, r.Key, r.Tenant, r.Refund, r.Payment, r.AmountMinor,
		r.Currency}
}

// Amount is the refund's money, or an error for an item that carries none.
func (r RefundItem) Amount() (orders.Money, error) {
	return itemAmount(r.AmountMinor, r.Currency, "refund", r.Refund)
}

// PayoutItem is the work item of a payout's workflow (ledger.PayoutWorkflowInput), as RefundItem
// is of a refund's: all its attempts ask the provider, to send the payout's money to the seller.
type PayoutItem struct {
	Version     int               `json:"v"` // WorkItemVersion
	Tenant      platform.TenantID `json:"tenant"`
	Payout      platform.PublicID `json:"payout"`
	Seller      int64             `json:"seller"`
	AmountMinor int64             `json:"amount_minor"`
	Currency    string            `json:"currency"`
	Key         int               `json:"key"`
	Seal        []byte            `json:"seal"`
}

// PayoutItemOf is the work item of the payout of amount to the seller, as read, not sealed.
func PayoutItemOf(tenant platform.TenantID, payout platform.PublicID, seller int64,
	amount orders.Money) PayoutItem {
	return PayoutItem{Version: WorkItemVersion, Tenant: tenant, Payout: payout, Seller: seller,
		AmountMinor: amount.Minor(), Currency: amount.Currency()}
}

func (p PayoutItem) fields() []any {
	return []any{"payout", p.Version, p.Key, p.Tenant, p.Payout, p.Seller, p.AmountMinor,
		p.Currency}
}

// Amount is the payout's money, or an error for an item that carries none.
func (p PayoutItem) Amount() (orders.Money, error) {
	return itemAmount(p.AmountMinor, p.Currency, "payout", p.Payout)
}

// Payee is whom the payout's money goes to.
func (p PayoutItem) Payee() Payee { return Payee{Tenant: p.Tenant, Seller: p.Seller} }

// RefundWorkflowInput is all the workflow of a refund is told, as WorkflowInput.
type RefundWorkflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Refund  platform.PublicID `json:"refund"`
}

// RefundWorkflowID is the id of the workflow Ops.OpenRefund enqueues of a refund: one per refund.
// Reconciliation hands a refund whose work stopped back to another (Ops.HandBackRefunds).
func RefundWorkflowID(tenant platform.TenantID, refund platform.PublicID) string {
	return fmt.Sprintf("refund:%d:%v", tenant, refund)
}

// WorkflowInputVersion is the Version of the inputs Ops.HandOver and Ops.OpenRefund write, and
// ledger.Ops.OpenPayouts and the hand-backs of reconciliation.
const WorkflowInputVersion = 1

// WorkItemVersion is the Version of a work item.
const WorkItemVersion = 1

// WorkflowID is the id of the workflow the checkout enqueues of a payment: one per payment, so that
// enqueuing it again enqueues nothing. Reconciliation hands a payment whose work stopped back to
// another, whose id adds the interval it was handed back in (Ops.HandBack).
func WorkflowID(tenant platform.TenantID, payment platform.PublicID) string {
	return fmt.Sprintf("pay:%d:%v", tenant, payment)
}
