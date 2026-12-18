package ledger

import (
	"fmt"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger/internal/ledgerdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
)

// PayoutStatus is the state of a payout: requested until the provider's word ends it, once.
type PayoutStatus string

// The states of a payout.
const (
	PayoutRequested PayoutStatus = "requested"
	// PayoutPaid: the money was sent.
	PayoutPaid PayoutStatus = "paid"
	// PayoutFailed: the provider refused. The seller is still owed, and a later run pays.
	PayoutFailed PayoutStatus = "failed"
)

// Final reports whether the state is one of a payout's and nothing follows it.
func (s PayoutStatus) Final() bool { return s == PayoutPaid || s == PayoutFailed }

// Payout is money of a marketplace being sent, or sent, to a seller.
type Payout struct {
	ID     platform.PublicID
	Status PayoutStatus
	Seller int64
	Amount orders.Money
}

// The workflow of a payout, on the payments' queue: OpenPayouts enqueues it (payments.QueueName,
// payments.WorkflowInputVersion).
const PayoutWorkflowName = "marketplace.payout"

// PayoutWorkflowInput is all the workflow of a payout is told: whose payout, and which.
type PayoutWorkflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Payout  platform.PublicID `json:"payout"`
}

// PayoutWorkflowID is the id of the workflow OpenPayouts enqueues of a payout: one per payout.
// Reconciliation hands a payout whose work stopped back to another (Ops.HandBackPayouts).
func PayoutWorkflowID(tenant platform.TenantID, payout platform.PublicID) string {
	return fmt.Sprintf("payout:%d:%v", tenant, payout)
}

// PostReleases queues the journals that make available what is still pending of the suborders
// released in this transaction (released, as fulfillment.Ops.Release returns them), and returns how
// many there were.
func (o Ops) PostReleases(released sqlgen.Arg[string]) *sqlgen.RowFuture[int64] {
	return o.pl.PostReleases(released, orders.Suborders(), int64(o.tenant))
}

// Payees is which sellers a page of a payout run pays: at most Limit, by id after After (0 for
// the first page), who were ever owed something available; of those named in Only, when it is not
// nil; and none named in Except.
type Payees struct {
	After  int64
	Limit  int
	Only   *[]int64
	Except []int64
}

// Payees queues the read of which sellers the page pays (as the text of a bigint[]), for
// OpenPayouts. released is what the same transaction released, a page of at most limit: after a
// full one there are none, for a page that follows may release more of the same sellers, and a
// payout is of all that the run releases.
func (o Ops) Payees(released sqlgen.Arg[string], pick Payees) *sqlgen.RowFuture[string] {
	var only *string
	if pick.Only != nil {
		only = new(platform.IDArray(*pick.Only))
	}
	return o.pl.Payees(ledgerdb.PayeesPipelineParams{TenantID: int64(o.tenant),
		AfterSeller: pick.After, Limit: int64(pick.Limit), Released: released,
		OnlySellers: only, ExceptSellers: platform.IDArray(pick.Except)})
}

// Opened is what a page of a payout run came to: the instant the run began (Before), how many
// sellers it looked at (Sellers, a full page of them when more may follow), the last of them
// (LastSeller, which the next page goes on after) and how many payouts it opened.
type Opened = ledgerdb.Opened

// OpenPayouts queues the payouts of a page of a payout run: of the sellers of payees (as Payees
// says them), those who are owed something available and have no payout under way get one, with
// its workflow, of all they have available up to orders.MaxDueMinor. before is the instant of the
// run (nil for the first page, which says it), after the seller the page went on after.
func (o Ops) OpenPayouts(payees sqlgen.Arg[string], before *time.Time,
	after int64) *sqlgen.RowFuture[Opened] {
	return o.pl.OpenPayouts(ledgerdb.OpenPayoutsPipelineParams{TenantID: int64(o.tenant),
		Before: before, AfterSeller: after, Payees: payees, MaxMinor: orders.MaxDueMinor,
		Workflow: PayoutWorkflowName, Queue: payments.QueueName,
		Version: payments.WorkflowInputVersion})
}

// PayoutReading is the future of a Payout.
type PayoutReading struct {
	row *sqlgen.RowFuture[ledgerdb.PayoutRow]
}

// Get returns the payout: sql.ErrNoRows when there is none.
func (r PayoutReading) Get() (Payout, error) {
	row, err := r.row.Get()
	if err != nil {
		return Payout{}, err
	}
	amount, err := orders.NewMoney(row.AmountMinor, row.Currency)
	if err != nil {
		return Payout{}, fmt.Errorf("ledger: payout %v: %w", row.PublicID, err)
	}
	return Payout{ID: row.PublicID, Status: PayoutStatus(row.Status), Seller: row.SellerID,
		Amount: amount}, nil
}

// Payout reads a payout.
func (o Ops) Payout(id platform.PublicID) PayoutReading {
	return PayoutReading{o.pl.ReadPayout(tenants.Currency(o.tenant), int64(o.tenant), id)}
}

// PayoutSeen are the conditions on what the provider's answer about a payout means, which
// ObservePayout locked: see ObservePayout in sqlgen.yaml for each. No two of them hold.
type PayoutSeen = ledgerdb.ObservePayoutConds

// PayoutObservation is an answer locked beside the payout it is about (ObservePayout): the
// conditions that decide what it means, and the payout's state under the lock.
type PayoutObservation struct {
	PayoutSeen
	row *sqlgen.RowFuture[string]
}

// Status is the payout's state before what the answer made of it: sql.ErrNoRows when there is no
// such payout.
func (o PayoutObservation) Status() (PayoutStatus, error) {
	s, err := o.row.Get()
	return PayoutStatus(s), err
}

// ObservePayout queues the lock of the payout with the provider's answer to the call that sends its
// money set beside it, for the conditions that decide what the answer means (PayoutSeen), and marks
// the payout attempted, as payments' Observe does a payment.
func (o Ops) ObservePayout(id platform.PublicID, answer payments.Report) PayoutObservation {
	row := o.pl.ObservePayout(string(answer.State), answer.Amount.Minor(),
		answer.Amount.Currency(), tenants.Currency(o.tenant), int64(o.tenant), id)
	o.pl.PayoutAttempted(int64(o.tenant), id)
	return PayoutObservation{ledgerdb.ObservePayoutWhere(row), row}
}

// EndPayout queues the end of a requested payout, as to says (PayoutPaid, which also posts its
// journal, or PayoutFailed, which posts nothing: journals record money that moved), where
// ObservePayout found it requested under the lock: the pipeline fails when it is not. It panics for
// another state (a programming error).
func (o Ops) EndPayout(id platform.PublicID, to PayoutStatus) {
	if !to.Final() {
		panic(fmt.Sprintf("ledger: a payout does not end %q", to))
	}
	o.pl.EndPayout(string(to), int64(o.tenant), id).AssertRows(1)
	if to == PayoutPaid {
		o.pl.PostPayout(int64(o.tenant), id).AssertFound().Label(labelPaid)
	}
}

// Across returns the control-plane view of the payouts on p, for reconciliation and the payout
// runs, which read only.
// The pipeline fails unless its role sees every tenant's rows.
func Across(p *sqlgen.Pipeline) Control {
	platform.RequireEveryTenant(p)
	return Control{ledgerdb.WrapPipeline(p)}
}

// Payable is a marketplace where a payout run has work at Before: money to release, or a seller
// owed something available with no payout under way.
type Payable = ledgerdb.Payable

// Payable reads at most limit marketplaces where a payout run has work, by id, after the one given
// (nil: the first page, which fixes the instant Before that a pass is of). releasable is what may
// be released of every marketplace, by when (fulfillment.Releasable).
func (c Control) Payable(releasable sqlgen.Query, after *Payable,
	limit int) *sqlgen.SliceFuture[Payable] {
	if after == nil {
		return c.pl.Payable(nil, 0, releasable, int64(limit)) // tenant ids start at 1
	}
	return c.pl.Payable(&after.Before, after.TenantID, releasable, int64(limit))
}

// PayoutStall is payments.Stall of the payouts, which have no window.
type PayoutStall = ledgerdb.PayoutStall

// StalledPayouts is payments.Control.StalledRefunds of the payouts still requested
// (Ops.HandBackPayouts).
func (c Control) StalledPayouts(idle time.Duration, after *PayoutStall,
	limit int) *sqlgen.SliceFuture[PayoutStall] {
	var last int64 // tenant ids start at 1
	if after != nil {
		last = after.TenantID
	}
	return c.pl.StalledPayouts(idle.Microseconds(), last, int64(limit))
}

// HandedBackPayout is a payout Ops.HandBackPayouts handed back, or gave up.
type HandedBackPayout = ledgerdb.HandedBackPayout

// HandBackPayouts is payments.Ops.HandBackRefunds of the tenant's payouts still requested
// (StalledPayouts), which it hands back to a new workflow each that begins as OpenPayouts' do.
func (o Ops) HandBackPayouts(s PayoutStall, idle time.Duration,
	limit int) *sqlgen.SliceFuture[HandedBackPayout] {
	return o.pl.HandBackPayouts(ledgerdb.HandBackPayoutsParams{TenantID: int64(o.tenant),
		Quiet: s.Quiet, IdleUs: idle.Microseconds(), Limit: int64(limit),
		Workflow: PayoutWorkflowName, Queue: payments.QueueName,
		Version: payments.WorkflowInputVersion})
}
