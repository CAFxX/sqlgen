package payflow

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// calls counts the calls of a method the fake answers, which all meet fault.
func (m *market) calls(of fakepay.Op, fault fakepay.Fault) func() int {
	var (
		mu sync.Mutex
		n  int
	)
	m.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		if op != of {
			return fakepay.OK
		}
		mu.Lock()
		defer mu.Unlock()
		n++
		return fault
	})
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return n
	}
}

// A payment the provider has not decided waits in the database: the notification may reach another
// worker than the one that began to wait, and wakes the workflow well before the wait ends. A
// redelivery sends no second message.
func TestANotificationWakesAWaitingWorkflowAfterARestart(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	m.calls(fakepay.Authorize, fakepay.Pend)
	id := m.order(t)
	workflow := payments.WorkflowID(m.Tenant, id)
	hour := func(c *Config) { c.RetryFirst, c.RetryMax = time.Hour, time.Hour }
	w := m.start(t, nil, hour)
	m.waits(t, workflow)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w = m.start(t, nil, hour)
	m.fake.Resolve(id, true)
	mail := m.fake.Mail()
	approved := mail[len(mail)-1]
	for _, again := range []bool{false, true} {
		d := get(m.pay.Notify(ctx, m.Tenant, approved.Body, approved.Signature))(t)
		if d.Outcome != payments.Applied || d.Duplicate != again {
			t.Fatalf("delivery %+v", d)
		}
	}
	if got, err := ended(w, workflow); err != nil || got != payments.Captured {
		t.Fatalf("ended %q, %v", got, err)
	}
	var sent int
	if err := m.super.QueryRow(`SELECT count(*) FROM dbos.notifications
		WHERE destination_uuid = $1`, workflow).Scan(&sent); err != nil || sent != 1 {
		t.Fatalf("%d messages (%v)", sent, err)
	}
	if n := len(m.fake.Captures(id)); n != 1 {
		t.Fatalf("%d captures", n)
	}
	// What DBOS records of the attempts, in tables without row-level security, is their state.
	rows := get(m.super.Query(`SELECT output FROM dbos.operation_outputs
		WHERE workflow_uuid = $1 AND function_name = 'advance'`, workflow))(t)
	defer rows.Close()
	attempts := 0
	for ; rows.Next(); attempts++ {
		var output []byte // portable JSON, as the input the checkout wrote
		if err := rows.Scan(&output); err != nil {
			t.Fatal(err)
		}
		var recorded map[string]any
		if err := json.Unmarshal(output, &recorded); err != nil {
			t.Fatalf("%s: %v", output, err)
		}
		left, _ := recorded["Left"].(float64)
		if of := time.Duration(left); of <= orders.PaymentWindow/2 || of > orders.PaymentWindow {
			t.Fatalf("%v left of a window of %v", of, orders.PaymentWindow)
		}
		got := slices.Sorted(maps.Keys(recorded))
		if !slices.Equal(got, []string{"Final", "Item", "Left", "Moved", "Status"}) {
			t.Fatalf("an attempt recorded %v", recorded)
		}
	}
	if err := rows.Err(); err != nil || attempts == 0 {
		t.Fatalf("%d attempts (%v)", attempts, err)
	}
}

// A checkout its buyer abandons waits out the payment window: it keeps no other order's payment
// from being taken, however low Concurrency is.
func TestAWaitingPaymentKeepsNoOtherFromBeingTaken(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	abandoned := m.order(t)
	m.fake.Script(func(op fakepay.Op, id platform.PublicID) fakepay.Fault {
		if op == fakepay.Authorize && id == abandoned {
			return fakepay.Pend
		}
		return fakepay.OK
	})
	w := m.start(t, nil, func(c *Config) {
		c.Concurrency, c.RetryFirst, c.RetryMax = 1, time.Hour, time.Hour
	})
	m.waits(t, payments.WorkflowID(m.Tenant, abandoned))
	next := m.order(t)
	got, err := ended(w, payments.WorkflowID(m.Tenant, next))
	if err != nil || got != payments.Captured {
		t.Fatalf("ended %q, %v", got, err)
	}
}

// A payment that never becomes final does not keep its workflow for ever: after its attempts it
// ends in error, the payment where it was, for someone to look at.
func TestTheWorkflowGivesUpAfterItsAttempts(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	asked := m.calls(fakepay.Authorize, fakepay.Unreachable)
	id := m.order(t)
	w := m.start(t, nil, func(c *Config) { c.Attempts = 3 })
	workflow := payments.WorkflowID(m.Tenant, id)
	_, err := ended(w, workflow)
	if err == nil || !strings.Contains(err.Error(), "not final after 3 attempts") {
		t.Fatalf("ended with %v", err)
	}
	if got := m.state(t, id); got.payment != "requires_authorization" || got.order != "placed" {
		t.Fatalf("%+v", got)
	}
	if n, status := asked(), m.workflowStatus(t, workflow); n != 3 || status != "ERROR" {
		t.Fatalf("%d calls, workflow %s", n, status)
	}
}

// What a workflow is told cannot reach past the marketplace it names (the payment is read in that
// tenant's scope), and an input of another version is not guessed at.
func TestAWorkflowToldTheWrongThingChangesNothing(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	asked := m.calls(fakepay.Authorize, fakepay.OK)
	id := m.order(t)
	other := m.d.NewTenant(t)
	m.exec(t, `DELETE FROM dbos.workflow_status`) // the order's own would take it
	enqueue := func(workflow string, version int, tenant platform.TenantID) {
		m.exec(t, `SELECT dbos.enqueue_workflow(workflow_name => $1, queue_name => $2,
				positional_args => ARRAY[json_build_object('v', $3::int, 'tenant', $4::bigint,
					'payment', $5::uuid)], workflow_id => $6)`, payments.WorkflowName,
			payments.QueueName, version, tenant, id, workflow)
	}
	enqueue("another tenant's", payments.WorkflowInputVersion, other)
	enqueue("another version", payments.WorkflowInputVersion+1, m.Tenant)
	// as the payment's, under another name
	enqueueAs := func(name, of, workflow string, version int) {
		m.exec(t, `SELECT dbos.enqueue_workflow(workflow_name => $1, queue_name => $2,
				positional_args => ARRAY[json_build_object('v', $3::int, 'tenant', $4::bigint,
					$7::text, $5::uuid)], workflow_id => $6)`, name,
			payments.QueueName, version, m.Tenant, id, workflow, of)
	}
	enqueueAs(payments.RefundWorkflowName, "refund", "a refund there is none of",
		payments.WorkflowInputVersion)
	enqueueAs(payments.RefundWorkflowName, "refund", "a refund of another version",
		payments.WorkflowInputVersion+1)
	enqueueAs(ledger.PayoutWorkflowName, "payout", "a payout there is none of",
		payments.WorkflowInputVersion)
	w := m.start(t, nil)
	for workflow, why := range map[string]string{"another tenant's": "has no payment",
		"another version":             "input of version 2",
		"a refund there is none of":   "has no refund",
		"a refund of another version": "input of version 2",
		"a payout there is none of":   "has no payout"} {
		if _, err := ended(w, workflow); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: ended with %v", workflow, err)
		}
	}
	if got := m.state(t, id); got.payment != "requires_authorization" || asked() != 0 {
		t.Fatalf("%+v, %d calls", got, asked())
	}
}

// A work item read back from DBOS's tables that the application did not seal as it is there,
// changed or sealed for another payment, ends the workflow before anything is asked;
// reconciliation hands the payment back to a new workflow, which ends it.
func TestAWorkflowWithAForgedItemAsksNothing(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	m.calls(fakepay.Authorize, fakepay.Pend)
	ids := m.orders(t, 3)
	changed, theirs, another := ids[0], ids[1], ids[2]
	workflow := func(id platform.PublicID) string { return payments.WorkflowID(m.Tenant, id) }
	hour := func(c *Config) { c.RetryFirst, c.RetryMax = time.Hour, time.Hour }
	w := m.start(t, nil, hour)
	for _, id := range ids {
		m.waits(t, workflow(id))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// As a writer of DBOS's tables would: the amount of one item, the item of another payment in
	// place of the other's, whose own workflow is then gone.
	m.exec(t, `UPDATE dbos.operation_outputs SET output = jsonb_set(output::jsonb,
			'{Item,amount_minor}', to_jsonb((output::jsonb #>> '{Item,amount_minor}')::bigint + 1))
		WHERE workflow_uuid = $1 AND function_name = 'advance'`, workflow(changed))
	m.exec(t, `UPDATE dbos.operation_outputs o SET output = jsonb_set(o.output::jsonb, '{Item}',
			a.output::jsonb -> 'Item')
		FROM dbos.operation_outputs a WHERE o.workflow_uuid = $1 AND a.workflow_uuid = $2
			AND o.function_name = 'advance' AND a.function_name = 'advance'`,
		workflow(theirs), workflow(another))
	m.exec(t, `DELETE FROM dbos.workflow_status WHERE workflow_uuid = $1`, workflow(another))
	var asked atomic.Int64 // calls of any method
	m.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		asked.Add(1)
		return fakepay.OK
	})
	// recovered from what DBOS recorded, and woken for its next step
	w = m.start(t, nil, hour)
	for _, id := range []platform.PublicID{changed, theirs} {
		if err := dbos.Send(w.dbos, workflow(id), "wake", payments.Topic); err != nil {
			t.Fatal(err)
		}
		_, err := ended(w, workflow(id))
		if err == nil || !strings.Contains(err.Error(), payments.ErrForged.Error()) {
			t.Errorf("%v: ended with %v", id, err)
		}
	}
	if n := asked.Load(); n != 0 {
		t.Fatalf("%d calls", n)
	}
	for _, id := range []platform.PublicID{changed, theirs} {
		m.overdue(t, id)
	}
	m.stall(t)
	m.start(t, nil, m.reconciling(t))
	m.becomes(t, changed, "expired")
	m.becomes(t, theirs, "expired")
	if got := m.state(t, another).payment; got != "authorization_pending" {
		t.Fatalf("the other payment is %s", got)
	}
}

// So are a refund's and a payout's: a changed item, or the item of another refund or payout, ends
// the workflow before anything is asked.
func TestARefundOrPayoutWorkflowWithAForgedItemAsksNothing(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	var pend atomic.Bool // refunds and payouts are pending, and then nothing is asked at all
	pend.Store(true)
	var asked atomic.Int64
	m.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		switch {
		case op != fakepay.Refund && op != fakepay.Payout:
			return fakepay.OK
		case pend.Load():
			return fakepay.Pend
		}
		asked.Add(1)
		return fakepay.OK
	})
	refunds := m.canceled(t, 3)
	sellers := m.owed(t, 2, 700)
	get(m.pay.PayOut(ctx, m.Tenant, 10, time.Minute, unexpected(t)))(t)
	refund := payments.RefundWorkflowID(m.Tenant, refunds[0].refund)
	swapped := payments.RefundWorkflowID(m.Tenant, refunds[1].refund)
	otherRefund := payments.RefundWorkflowID(m.Tenant, refunds[2].refund)
	theirs := ledger.PayoutWorkflowID(m.Tenant, m.payoutOf(t, sellers[0]))
	another := ledger.PayoutWorkflowID(m.Tenant, m.payoutOf(t, sellers[1]))
	hour := func(c *Config) { c.RetryFirst, c.RetryMax = time.Hour, time.Hour }
	w := m.start(t, nil, hour)
	for _, workflow := range []string{refund, swapped, otherRefund, theirs, another} {
		m.waits(t, workflow)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// As a writer of DBOS's tables would: the amount of a refund's item; the item of another
	// refund or payout, validly sealed, in place of one's own, whose workflow is then gone.
	m.exec(t, `UPDATE dbos.operation_outputs SET output = jsonb_set(output::jsonb,
			'{Refund,amount_minor}', to_jsonb((output::jsonb #>> '{Refund,amount_minor}')::bigint
			+ 1)) WHERE workflow_uuid = $1 AND function_name = 'advance'`, refund)
	for kind, swap := range map[string][2]string{"Refund": {swapped, otherRefund},
		"Payout": {theirs, another}} {
		m.exec(t, `UPDATE dbos.operation_outputs o SET output = jsonb_set(o.output::jsonb,
				ARRAY[$3], a.output::jsonb -> $3)
			FROM dbos.operation_outputs a WHERE o.workflow_uuid = $1 AND a.workflow_uuid = $2
				AND o.function_name = 'advance' AND a.function_name = 'advance'`,
			swap[0], swap[1], kind)
		m.exec(t, `DELETE FROM dbos.workflow_status WHERE workflow_uuid = $1`, swap[1])
	}
	pend.Store(false)
	w = m.start(t, nil, hour)
	for _, workflow := range []string{refund, swapped, theirs} {
		if err := dbos.Send(w.dbos, workflow, "wake", payments.Topic); err != nil {
			t.Fatal(err)
		}
		_, err := ended(w, workflow)
		if err == nil || !strings.Contains(err.Error(), payments.ErrForged.Error()) {
			t.Errorf("%s: ended with %v", workflow, err)
		}
	}
	if n := asked.Load(); n != 0 {
		t.Fatalf("%d calls", n)
	}
	for _, r := range refunds {
		if got := m.refundStatus(t, r.refund); got != "requested" {
			t.Errorf("the refund %v is %s", r.refund, got)
		}
	}
}

// A refund's workflow that wakes after something else ended its refund (reconciliation, or another
// worker) asks again under the refund's key: the provider returns nothing more, and the database
// finds the answer no news, so the workflow ends as the refund did.
func TestARefundEndedMeanwhileEndsItsWorkflowWithNothingMore(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	m.calls(fakepay.Refund, fakepay.Pend)
	r := m.canceled(t, 1)[0]
	workflow := payments.RefundWorkflowID(m.Tenant, r.refund)
	w := m.start(t, nil, func(c *Config) { c.RetryFirst, c.RetryMax = time.Hour, time.Hour })
	m.waits(t, workflow)
	m.fake.Script(nil)
	m.fake.ResolveRefunds(r.payment, true)
	item, _, err := m.pay.BeginRefund(ctx, m.Tenant, r.refund)
	if got := get(m.pay.AttemptRefund(ctx, get(item, err)(t)))(t); got != payments.RefundDone {
		t.Fatalf("the refund is %s", got)
	}
	if err := dbos.Send(w.dbos, workflow, "wake", payments.Topic); err != nil {
		t.Fatal(err)
	}
	if got, err := endedAs[payments.RefundStatus](w, workflow); err != nil ||
		got != payments.RefundDone {
		t.Fatalf("the workflow ended %s, %v", got, err)
	}
	if got := m.fake.Refunds(r.payment); len(got) != 1 {
		t.Fatalf("returned %v", got)
	}
	if got := m.logs.matching("ERROR"); len(got) != 0 { // the answer agrees: no news
		t.Errorf("logged %q", got)
	}
}

func TestStartRefusesWhatItCannotRunOn(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t)
	quiet := Config{ExecutorID: "worker", Logger: slog.New(&logs{})}
	super := d.OpenSuperuser(t)
	connect := func(role string, conns int32) *pgxpool.Pool {
		config := get(pgxpool.ParseConfig(d.DSN(role)))(t)
		config.MaxConns = conns
		pool := get(pgxpool.NewWithConfig(ctx, config))(t)
		t.Cleanup(pool.Close)
		return pool
	}
	refused := func(why string, pool *pgxpool.Pool) {
		if w, err := Start(pool, nil, quiet); err == nil {
			w.Close()
			t.Errorf("started %s", why)
		}
	}
	// the operator has nothing of DBOS's schema
	refused("without privileges", connect(platform.RoleOperator, 2))
	pool := connect(platform.RoleApp, 2)
	refused("on one connection", connect(platform.RoleApp, 1))
	// a grant missing is found at the start, not by the first payment
	for _, grant := range []string{"INSERT ON dbos.queues", "UPDATE ON dbos.workflow_status"} {
		if _, err := super.Exec("REVOKE " + grant + " FROM " + platform.RoleApp); err != nil {
			t.Fatal(err)
		}
		refused("without "+grant, pool)
		if _, err := super.Exec("GRANT " + grant + " TO " + platform.RoleApp); err != nil {
			t.Fatal(err)
		}
	}
	for name, cfg := range map[string]Config{
		"a control plane without its sweep": {ExecutorID: "w",
			Control: d.Platform(t, platform.RoleOperator)},
		"no executor id":    {},
		"negative poll":     {ExecutorID: "w", Poll: -1},
		"negative attempts": {ExecutorID: "w", Attempts: -1},
		"negative limit":    {ExecutorID: "w", Concurrency: -1},
		"max below first":   {ExecutorID: "w", RetryFirst: time.Hour, RetryMax: time.Minute},
		"negative period":   {ExecutorID: "w", ReconcileEvery: -1},
		"negative grace":    {ExecutorID: "w", Grace: -1},
	} {
		if _, err := Start(pool, nil, cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// answering is a Payments of which only Begin, which reads nothing, and Attempt are called.
type answering struct {
	Payments
	attempt func(context.Context) (payments.WorkItem, error)
}

func (a answering) Begin(context.Context, platform.TenantID,
	platform.PublicID) (payments.WorkItem, error) {
	return payments.WorkItem{Version: payments.WorkItemVersion, Seq: 1}, nil
}

func (a answering) Attempt(ctx context.Context, _ payments.WorkItem) (payments.WorkItem, error) {
	return a.attempt(ctx)
}

// Concurrency bounds the attempts under way, and the wait for a turn is none of an attempt's time.
// A shutdown ends that wait with nothing attempted.
func TestAttemptsTakeTurns(t *testing.T) {
	t.Parallel()
	for _, bound := range []int{1, 3} {
		synctest.Test(t, func(t *testing.T) {
			const attempts = 7
			var (
				mu                sync.Mutex
				under, most, made int
			)
			count := func(by int) {
				mu.Lock()
				defer mu.Unlock()
				under += by
				most = max(most, under)
				made += max(by, 0)
			}
			w := &Worker{cfg: Config{AttemptTimeout: time.Minute},
				turns: make(chan struct{}, bound)}
			w.payments = answering{attempt: func(ctx context.Context) (payments.WorkItem, error) {
				deadline, _ := ctx.Deadline()
				if has := time.Until(deadline); has != time.Minute {
					t.Errorf("an attempt began with %v of its minute", has)
				}
				count(1)
				defer count(-1)
				time.Sleep(40 * time.Second) // of the bubble's clock
				return payments.WorkItem{Version: payments.WorkItemVersion, Seq: 1,
					LeftUs: time.Second.Microseconds(), At: time.Now()}, nil
			}}
			var all sync.WaitGroup
			for range attempts {
				all.Go(func() {
					at, err := w.attempt(t.Context(), w.paying(payments.WorkflowInput{}), found{})
					if err != nil || at.Left != time.Second {
						t.Errorf("found %+v, %v", at, err)
					}
				})
			}
			all.Wait()
			if most != bound || made != attempts {
				t.Fatalf("%d at once of %d attempts, bound %d", most, made, bound)
			}

			for range bound {
				w.turns <- struct{}{}
			}
			stopping, stop := context.WithCancel(t.Context())
			stopped := make(chan error)
			go func() {
				_, err := w.attempt(stopping, w.paying(payments.WorkflowInput{}), found{})
				stopped <- err
			}()
			synctest.Wait()
			stop()
			if err := <-stopped; !errors.Is(err, context.Canceled) || made != attempts {
				t.Fatalf("stopped with %v, %d attempts", err, made)
			}
		})
	}
}

// scripted is a Payments whose Begin and attempts answer what the test says, in turn.
type scripted struct {
	Payments
	begun    error
	answers  []answer
	attempts int
}

type answer struct {
	item payments.WorkItem
	err  error
}

func (s *scripted) Begin(context.Context, platform.TenantID,
	platform.PublicID) (payments.WorkItem, error) {
	return s.item(1, payments.RequiresAuthorization, payments.CallAuthorize), s.begun
}

func (s *scripted) Attempt(context.Context, payments.WorkItem) (payments.WorkItem, error) {
	a := s.answers[s.attempts]
	s.attempts++
	return a.item, a.err
}

// item is a work item of the payment of scriptedInput.
func (*scripted) item(seq int, status payments.Status, call payments.Call) payments.WorkItem {
	return payments.WorkItem{Version: payments.WorkItemVersion, Tenant: scriptedInput.Tenant,
		Payment: scriptedInput.Payment, Seq: seq, Status: status, Call: call}
}

var scriptedInput = payments.WorkflowInput{Tenant: 3, Payment: platform.PublicID{3}}

// A step of a payment attempts again while the payment moves to a call that is due at once, and
// ends as soon as what comes next waits: the provider, time, a notification, or a failed attempt.
// A workflow's own item of another payment, or no payment at all, ends the workflow.
func TestAStepMakesTheMovesDueAtOnce(t *testing.T) {
	t.Parallel()
	var s scripted
	authorized := s.item(2, payments.Authorized, payments.CallSecure)
	capturing := s.item(3, payments.Capturing, payments.CallCapture)
	captured := s.item(4, payments.Captured, payments.CallNone)
	pending := s.item(2, payments.AuthorizationPending, payments.CallRetrieve)
	unanswered := errors.New("no answer")
	theirs := capturing
	theirs.Payment = platform.PublicID{4}
	for _, c := range []struct {
		name     string
		begun    error
		answers  []answer
		attempts int
		want     found // without Left and Item, which are of the last item
		err      error
	}{
		{name: "captured", answers: []answer{{authorized, nil}, {capturing, nil}, {captured, nil}},
			attempts: 3, want: found{Status: "captured", Final: true, Moved: true}},
		{name: "pending", answers: []answer{{pending, nil}}, attempts: 1,
			want: found{Status: "authorization_pending", Moved: true}},
		{name: "unanswered", answers: []answer{{s.item(1, payments.RequiresAuthorization,
			payments.CallAuthorize), unanswered}}, attempts: 1,
			want: found{Status: "requires_authorization"}},
		{name: "moved, then unanswered", answers: []answer{{authorized, nil}, {capturing, nil},
			{capturing, unanswered}}, attempts: 3, want: found{Status: "capturing", Moved: true}},
		{name: "moved, and an error with it", answers: []answer{{capturing, app.ErrUnconfirmed}},
			attempts: 1, want: found{Status: "capturing", Moved: true}},
		{name: "a move too many", answers: []answer{{authorized, nil}, {capturing, nil},
			{s.item(4, payments.Capturing, payments.CallCapture), nil}}, attempts: runOfMoves,
			want: found{Status: "capturing", Moved: true}},
		{name: "not read", begun: unanswered},
		{name: "no payment", begun: app.ErrNotFound, err: app.ErrNotFound},
		{name: "no longer a payment", answers: []answer{{authorized, app.ErrNotFound}},
			attempts: 1, err: app.ErrNotFound},
		{name: "forged", answers: []answer{{authorized, payments.ErrForged}}, attempts: 1,
			err: payments.ErrForged},
		{name: "the item of another payment", answers: []answer{{authorized, nil}, {theirs, nil}},
			attempts: 2, err: payments.ErrForged},
	} {
		s := &scripted{begun: c.begun, answers: c.answers}
		w := &Worker{cfg: Config{Logger: slog.New(slog.DiscardHandler)}, payments: s}
		got, err := w.paying(scriptedInput)(t.Context(), found{})
		if s.attempts != c.attempts {
			t.Errorf("%s: %d attempts", c.name, s.attempts)
		}
		if c.err != nil {
			if !errors.Is(err, c.err) || got.Item != nil {
				t.Errorf("%s: %+v, %v", c.name, got, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		if c.attempts == 0 {
			if got != (found{}) {
				t.Errorf("%s: %+v", c.name, got)
			}
			continue
		}
		last := c.answers[c.attempts-1].item
		if got.Item == nil || !reflect.DeepEqual(*got.Item, last) {
			t.Errorf("%s: left %+v", c.name, got.Item)
		}
		got.Item, got.Left = nil, 0
		if got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

// An attempt waiting for its turn when its worker stops is not lost with it.
func TestAWorkerStoppedBeforeAnAttemptsTurnLeavesItToTheNext(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	one := func(c *Config) { c.Concurrency = 1 }
	w := m.start(t, nil, one)
	w.turns <- struct{}{} // an attempt that does not end
	id := m.order(t)
	workflow := payments.WorkflowID(m.Tenant, id)
	eventually(t, "the workflow is taken", func() bool {
		return m.workflowStatus(t, workflow) == "PENDING"
	})
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if status := m.workflowStatus(t, workflow); status != "PENDING" {
		t.Fatalf("left %s", status)
	}
	got, err := ended(m.start(t, nil, one), workflow)
	if err != nil || got != payments.Captured {
		t.Fatalf("ended %q, %v", got, err)
	}
}

// The wait doubles from RetryFirst to at most RetryMax, and never runs past the end of the payment
// window by more than RetryFirst.
func TestWait(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(3, 4))
	size := func() time.Duration {
		return 1 + time.Duration(random.Int64N(math.MaxInt64>>random.IntN(62)))
	}
	for range 2000 {
		a, b := size(), size()
		c := Config{RetryFirst: min(a, b), RetryMax: max(a, b)}
		if got := c.wait(0, 0); got != c.RetryFirst {
			t.Fatalf("%+v: the first wait is %v", c, got)
		}
		idle, left := random.IntN(70), size()
		d, next := c.wait(idle, 0), c.wait(idle+1, 0)
		doubled := c.RetryMax
		if d <= c.RetryMax/2 {
			doubled = 2 * d
		}
		if d < c.RetryFirst || d > c.RetryMax || next != doubled {
			t.Fatalf("%+v: waits %v after %d, then %v", c, d, idle, next)
		}
		got := c.wait(idle, left)
		switch {
		case got > d || got <= 0:
			t.Fatalf("%+v: %v with %v left, %v without a window", c, got, left, d)
		case got < d && got-c.RetryFirst != left:
			t.Fatalf("%+v: cut to %v with %v left", c, got, left)
		case got == d && left < d-c.RetryFirst:
			t.Fatalf("%+v: %v runs past the %v left", c, got, left)
		}
	}
}

// DBOS lets the environment override the application version, and a worker of another version would
// never recover what this application's left.
//
//sqlgen:serial it sets an environment variable of the process
func TestStartRefusesAnOverriddenVersion(t *testing.T) {
	t.Setenv("DBOS__APPVERSION", "another")
	config := get(pgxpool.ParseConfig(testpg.Get(t).DSN(platform.RoleApp)))(t)
	pool := get(pgxpool.NewWithConfig(ctx, config))(t)
	defer pool.Close()
	w, err := Start(pool, nil, Config{ExecutorID: "worker", Logger: slog.New(&logs{})})
	if err == nil || !strings.Contains(err.Error(), "DBOS__APPVERSION") {
		w.Close()
		t.Fatalf("started: %v", err)
	}
}

// slow is the market's fake, whose first capture is answered only when the test says.
type slow struct {
	*fakepay.Provider
	first    atomic.Bool
	captured chan struct{} // closed when the first has taken the money
	answer   chan struct{}
}

func (s *slow) Capture(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	report, err := s.Provider.Capture(ctx, key, id, amount)
	if s.first.CompareAndSwap(false, true) {
		close(s.captured)
		select {
		case <-s.answer:
		case <-ctx.Done():
			return payments.Report{}, ctx.Err()
		}
	}
	return report, err
}

// Two workers of one executor id (one started before the process it replaces has stopped) run the
// same workflow at once: the money is still taken once, and both end with the same.
func TestTwoWorkersOfOneExecutorTakeTheMoneyOnce(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	id := m.order(t)
	workflow := payments.WorkflowID(m.Tenant, id)
	provider := &slow{Provider: m.fake, captured: make(chan struct{}), answer: make(chan struct{})}
	old := m.start(t, m.through(provider))
	select {
	case <-provider.captured:
	case <-time.After(patience):
		t.Fatal("no capture")
	}
	replacement := m.start(t, m.through(provider))
	if got, err := ended(replacement, workflow); err != nil || got != payments.Captured {
		t.Fatalf("the replacement ended %q, %v", got, err)
	}
	close(provider.answer)
	if got, err := ended(old, workflow); err != nil || got != payments.Captured {
		t.Fatalf("the replaced ended %q, %v", got, err)
	}
	want := state{payment: "captured", order: "paid", holds: "confirmed",
		history: "created authorized capture_started captured", journals: 1, booked: due}
	if got := m.state(t, id); got != want {
		t.Fatalf("%+v", got)
	}
	if n := len(m.fake.Captures(id)); n != 1 {
		t.Fatalf("%d captures", n)
	}
}

// What a pass could not settle is logged as what it is, at Error when a person has to look.
func TestFindingsSayWhatTheyAreAbout(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	w := &Worker{cfg: Config{Logger: slog.New(slog.NewTextHandler(&out, nil))}}
	id := platform.PublicID{1}
	for says, f := range map[string]app.Finding{
		`level=WARN msg="payflow: a payment is not ended"`:    {Payment: id},
		`level=ERROR msg="payflow: a payment needs a person"`: {Status: payments.Capturing},
		`level=WARN msg="payflow: a refund is not ended"`:     {Payment: id, Refund: id},
		`level=ERROR msg="payflow: a refund needs a person"`: {Refund: id,
			RefundStatus: payments.RefundDeclined},
		`level=ERROR msg="payflow: an overdue shipment needs a person"`: {Suborder: id},
		`level=ERROR msg="payflow: an overdue return needs a person"`:   {Return: id},
		`level=WARN msg="payflow: an overdue shipment is not ended"`: {Suborder: id,
			Err: errors.Join(app.ErrHeld, &pgconn.PgError{Code: "55P03"})},
		`level=WARN msg="payflow: a payout is not ended"`: {Payout: id,
			PayoutStatus: ledger.PayoutRequested},
		`level=ERROR msg="payflow: a payout needs a person"`: {Payout: id,
			PayoutStatus: ledger.PayoutFailed},
		`level=ERROR msg="payflow: a marketplace's payout run needs a person" tenant=8`: {
			Tenant: 8, Err: errors.Join(app.ErrNotPaidOut, context.DeadlineExceeded)},
		`level=ERROR msg="payflow: the release of a seller's money needs a person" tenant=10`: {
			Tenant: 10, Seller: 4, Suborder: id, Err: errors.New("refused")},
		`level=WARN msg="payflow: a seller's payout is not ended" tenant=11`: {Tenant: 11,
			Seller: 4, Err: app.ErrHeld},
		`level=ERROR msg="payflow: a marketplace's sweep needs a person" tenant=9`: {Tenant: 9,
			Err: errors.Join(app.ErrNotSwept, context.DeadlineExceeded)},
		`level=ERROR msg="payflow: a refund needs a person" tenant=7`: {Tenant: 7, Refund: id,
			RefundStatus: payments.RefundRequested, Err: app.ErrUnrecorded},
	} {
		out.Reset()
		w.report(context.Background())(f)
		if !strings.Contains(out.String(), says) {
			t.Errorf("%+v logged %q, want %s", f, out.String(), says)
		}
	}
}
