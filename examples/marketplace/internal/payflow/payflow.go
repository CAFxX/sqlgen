// Package payflow runs the durable workflows that move the money, on DBOS: one that takes the money
// of every order, one that returns that of every refund and one that sends that of every payout.
//
// A checkout enqueues one workflow per order in its own transaction (payments.Ops.HandOver), a
// cancellation or a return's receipt one per refund in its own (payments.Ops.OpenRefund), and a
// payout run one per payout (ledger.Ops.OpenPayouts). A workflow calls app.Payments.Attempt,
// AdvanceRefund or AdvancePayout until what it is about is final: in steps, each of which goes as
// far as it can without waiting, and a wait after each, which a notification of the provider ends
// for a payment (Worker.Notify). All it concludes is in the application's tables: DBOS records
// which steps were made and what state each found (of a payment, the work item of the next step, so
// that no attempt reads the payment before it calls the provider), so that a workflow interrupted
// anywhere continues in the next worker of the same executor id. A step that was under way is made
// again from its start: that its attempts are safe to repeat, with the provider's idempotency keys,
// is what makes the workflow safe.
//
// A workflow may never finish: it gives up, DBOS marks it failed, or its executor id is retired. So
// a worker given the control plane's database also reconciles (Config.Control), on a timer of its
// own and not as a DBOS workflow, which would share the fate of what it backs up; on the same timer
// it cancels what sellers did not ship in time and expires what buyers did not send back in time
// (Config.Fulfillment), and on another it makes the payout runs.
package payflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

const (
	// appName and appVersion are DBOS's names of this application. The version is fixed on purpose
	// (DBOS would use a hash of the binary): a worker recovers only workflows of its own version,
	// and a deployment must recover those the previous one left. What a change of the workflow must
	// keep is said at payments.WorkflowName.
	appName    = "marketplace"
	appVersion = "marketplace"

	stepName = "advance"

	// reconcilePage is how many rows reconciliation, the sweep and a payout run take at a time.
	reconcilePage = 100

	// shutdownWait bounds each stage of Close (DBOS waits up to it for each of its parts).
	shutdownWait = 30 * time.Second
)

// Payments is what a worker drives: app.Payments.
type Payments interface {
	Begin(ctx context.Context, tenant platform.TenantID,
		id platform.PublicID) (payments.WorkItem, error)
	Attempt(ctx context.Context, item payments.WorkItem) (payments.WorkItem, error)
	Notify(ctx context.Context, tenant platform.TenantID, body []byte,
		signature string) (payments.Delivery, error)
	AdvanceRefund(ctx context.Context, tenant platform.TenantID,
		id platform.PublicID) (payments.Refund, error)
	AdvancePayout(ctx context.Context, tenant platform.TenantID,
		id platform.PublicID) (ledger.Payout, error)
	PayOutAll(ctx context.Context, control *platform.DB, page int, attempt time.Duration,
		found func(app.Finding)) (app.Run, error)
	Reconcile(ctx context.Context, control *platform.DB, r app.Reconciliation,
		found func(app.Finding)) (app.Tally, error)
}

// Sweeper is what ends the shipments and returns past their time: app.Fulfillment.
type Sweeper interface {
	Sweep(ctx context.Context, control *platform.DB, page int, attempt time.Duration,
		found func(app.Finding)) (app.Swept, error)
}

// Config tunes a worker. A zero field takes its default, except ExecutorID.
type Config struct {
	// ExecutorID names this worker among those of the database, and must be the same when it starts
	// again: what it was running when it stopped is recovered by the next worker of that name.
	ExecutorID string
	// Poll is how often the queue is looked at for new workflows (1s).
	Poll time.Duration
	// RetryFirst and RetryMax are the wait after a step that did not end the payment, refund or
	// payout: it doubles from the first (1s) to at most the second (15m), starting again from the
	// first after a step that moved the payment, and ends early when the payment window does, or
	// when a notification arrives.
	RetryFirst, RetryMax time.Duration
	// Attempts bounds the steps of a workflow (500, about five days of waits): past it the
	// workflow ends in error and the payment, refund or payout stays where it is, for
	// reconciliation.
	Attempts int
	// AttemptTimeout bounds one attempt, the provider's calls included, one step of the sweep and
	// one round trip of a payout run (30s), not the wait for its step's turn.
	AttemptTimeout time.Duration
	// Concurrency bounds the steps under way at a time (1000). A waiting workflow takes none of
	// it, and nothing here bounds how many wait: each open payment, refund and payout is held in
	// memory.
	Concurrency int
	// Control is the control plane's database (platform.RoleOperator). With one the worker
	// reconciles (app.Payments.Reconcile): as it starts and every ReconcileEvery (5m) it takes on
	// the payments of every marketplace that are not final Grace (15m) after their window, one at a
	// time beside Concurrency, and logs what remains, at Error what needs a person. After each pass
	// it cancels the shipments and expires the returns past their time (Fulfillment, which Control
	// requires); and as it starts and every PayoutEvery (24h) it makes the payout run of every
	// marketplace. Any number of workers may and at least one must, or what a workflow does not
	// finish stays open, no deadline is kept and no seller is paid.
	Control               *platform.DB
	Fulfillment           Sweeper
	ReconcileEvery, Grace time.Duration
	PayoutEvery           time.Duration
	// Logger gets the worker's and DBOS's logs (slog.Default()).
	Logger *slog.Logger
}

func (c Config) withDefaults() (Config, error) {
	if c.ExecutorID == "" {
		return c, errors.New("payflow: Config.ExecutorID is required")
	}
	for _, v := range []struct {
		field *time.Duration
		def   time.Duration
	}{{&c.Poll, time.Second}, {&c.RetryFirst, time.Second}, {&c.RetryMax, 15 * time.Minute},
		{&c.AttemptTimeout, 30 * time.Second}, {&c.ReconcileEvery, 5 * time.Minute},
		{&c.Grace, 15 * time.Minute}, {&c.PayoutEvery, 24 * time.Hour}} {
		if *v.field < 0 {
			return c, errors.New("payflow: a negative duration in Config")
		}
		if *v.field == 0 {
			*v.field = v.def
		}
	}
	if c.Attempts < 0 || c.Concurrency < 0 || c.RetryMax < c.RetryFirst {
		return c, errors.New("payflow: Config bounds are negative or RetryMax < RetryFirst")
	}
	if c.Control != nil && c.Fulfillment == nil {
		return c, errors.New("payflow: Config.Control is given without Config.Fulfillment: " +
			"no shipment would be canceled when its time is past")
	}
	if c.Attempts == 0 {
		c.Attempts = 500
	}
	if c.Concurrency == 0 {
		c.Concurrency = 1000
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c, nil
}

// wait is how long to wait after the idle-th attempt in a row that did not move what the workflow
// is about, whose window ends in left (not positive: it has, or it has none).
func (c Config) wait(idle int, left time.Duration) time.Duration {
	d := c.RetryFirst
	for ; idle > 0 && d < c.RetryMax; idle-- {
		if d > c.RetryMax/2 {
			d = c.RetryMax
		} else {
			d *= 2
		}
	}
	// Just past the window, not at it: the attempt must find the payment overdue.
	if left > 0 && left < d-c.RetryFirst {
		d = left + c.RetryFirst
	}
	return d
}

// Worker runs the workflows until closed.
type Worker struct {
	cfg      Config
	payments Payments
	dbos     dbos.Context
	turns    chan struct{}      // holds one value for each attempt under way
	stop     context.CancelFunc // ends reconciliation, whose goroutine is passes
	passes   sync.WaitGroup
}

// Start launches a worker: it recovers the workflows its executor id left, then takes enqueued
// ones. pool connects as platform.RoleApp to the database bootstrap.Migrate prepared; it stays the
// caller's, to close after the worker.
func Start(pool *pgxpool.Pool, p Payments, cfg Config) (*Worker, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if n := pool.Config().MaxConns; n < 2 {
		return nil, fmt.Errorf("payflow: the pool has %d connection: DBOS listens on one and "+
			"needs another to work", n)
	}
	// Only Close ends the worker: DBOS takes the cancellation of the context it is given for the
	// cancellation of every workflow under way, for good, so no caller's context goes in (a
	// process's shutdown signal would strand the payments it interrupts).
	d, err := dbos.NewContext(context.Background(), dbos.Config{AppName: appName,
		ApplicationVersion: appVersion, ExecutorID: cfg.ExecutorID, SystemDBPool: pool,
		SkipMigrations: true, Logger: cfg.Logger})
	if err != nil {
		return nil, fmt.Errorf("payflow: %w", err)
	}
	w := &Worker{cfg: cfg, payments: p, dbos: d,
		turns: make(chan struct{}, cfg.Concurrency), stop: func() {}}
	// DBOS__APPVERSION overrides the version: workflows of the fixed one would never be recovered.
	if got := dbos.GetApplicationVersion(d); got != appVersion {
		return nil, errors.Join(fmt.Errorf("payflow: DBOS's application version is %q, not %q: "+
			"unset DBOS__APPVERSION", got, appVersion), w.Close())
	}
	dbos.RegisterWorkflow(d, w.payment, dbos.WithWorkflowName(payments.WorkflowName))
	dbos.RegisterWorkflow(d, w.refund, dbos.WithWorkflowName(payments.RefundWorkflowName))
	dbos.RegisterWorkflow(d, w.payout, dbos.WithWorkflowName(ledger.PayoutWorkflowName))
	// No worker concurrency of DBOS's: it counts waiting workflows, so that abandoned checkouts
	// would keep new orders from being taken within their window.
	if _, err := dbos.RegisterQueue(d, payments.QueueName,
		dbos.WithQueueBasePollingInterval(cfg.Poll)); err != nil {
		return nil, errors.Join(fmt.Errorf("payflow: register queue: %w", err), w.Close())
	}
	if err := dbos.Launch(d); err != nil {
		return nil, errors.Join(fmt.Errorf("payflow: launch: %w", err), w.Close())
	}
	if cfg.Control != nil {
		ctx, stop := context.WithCancel(context.Background())
		w.stop = stop
		w.passes.Go(func() { w.reconcile(ctx) })
	}
	return w, nil
}

// Close stops the worker. Workflows under way are interrupted, not cancelled: the next worker of
// the same executor id takes them up. So is a pass of reconciliation, which the next one repeats.
func (w *Worker) Close() error {
	w.stop()
	w.passes.Wait()
	return dbos.Shutdown(w.dbos, shutdownWait)
}

// reconcile makes a pass and the payout runs at once, then a pass every ReconcileEvery
// (reconciliation, then the sweep) and the runs every PayoutEvery, until ctx ends.
func (w *Worker) reconcile(ctx context.Context) {
	tick := time.NewTicker(w.cfg.ReconcileEvery)
	defer tick.Stop()
	runs := time.NewTicker(w.cfg.PayoutEvery)
	defer runs.Stop()
	w.pass(ctx)
	w.payOut(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			w.pass(ctx)
		case <-runs.C:
			w.payOut(ctx)
		}
	}
}

// payOut makes the payout run of every marketplace.
func (w *Worker) payOut(ctx context.Context) {
	run, err := w.payments.PayOutAll(ctx, w.cfg.Control, reconcilePage, w.cfg.AttemptTimeout,
		w.report(ctx))
	switch {
	case ctx.Err() != nil:
	case err != nil:
		w.cfg.Logger.ErrorContext(ctx, "payflow: the payout runs failed", "error", err)
	case run != app.Run{}:
		w.cfg.Logger.InfoContext(ctx, "payflow: paid out", "released", run.Released,
			"payouts", run.Opened)
	}
}

func (w *Worker) pass(ctx context.Context) {
	how := app.Reconciliation{Grace: w.cfg.Grace, Attempt: w.cfg.AttemptTimeout,
		Page: reconcilePage}
	tally, err := w.payments.Reconcile(ctx, w.cfg.Control, how, w.report(ctx))
	switch {
	case ctx.Err() != nil:
		return
	case err != nil:
		w.cfg.Logger.ErrorContext(ctx, "payflow: reconciliation failed", "error", err)
	case tally != app.Tally{}:
		w.cfg.Logger.InfoContext(ctx, "payflow: reconciled", "ended", tally.Ended,
			"open", tally.Open, "disputed", tally.Disputed, "declined", tally.Declined)
	}
	swept, err := w.cfg.Fulfillment.Sweep(ctx, w.cfg.Control, reconcilePage,
		w.cfg.AttemptTimeout, w.report(ctx))
	switch {
	case ctx.Err() != nil:
	case err != nil:
		w.cfg.Logger.ErrorContext(ctx, "payflow: the sweep failed", "error", err)
	case swept != app.Swept{}:
		w.cfg.Logger.InfoContext(ctx, "payflow: ended what was past its time",
			"shipments_canceled", swept.Canceled, "returns_expired", swept.Expired)
	}
}

// report logs what a pass could not settle, at Error what needs a person.
func (w *Worker) report(ctx context.Context) func(app.Finding) {
	return func(f app.Finding) {
		what := "a payment"
		switch {
		case f.Suborder != platform.PublicID{}:
			what = "an overdue shipment"
		case f.Return != platform.PublicID{}:
			what = "an overdue return"
		case f.Refund != platform.PublicID{}:
			what = "a refund"
		case f.Payout != platform.PublicID{}:
			what = "a payout"
		case f.Payment == platform.PublicID{} && f.Status == "" && f.Event == "":
			what = "a payout run"
		}
		level, says := slog.LevelWarn, " is not ended"
		if f.NeedsPerson() {
			level, says = slog.LevelError, " needs a person"
		}
		w.cfg.Logger.Log(ctx, level, "payflow: "+what+says, "tenant", f.Tenant,
			"payment", f.Payment, "status", f.Status, "refund", f.Refund,
			"refund_status", f.RefundStatus, "suborder", f.Suborder, "return", f.Return,
			"payout", f.Payout, "payout_status", f.PayoutStatus, "provider", f.Provider,
			"event", f.Event, "reason", f.Err)
	}
}

// Notify is app.Payments.Notify and, when the notification moved the payment, wakes its workflow.
// Waking is best effort: a workflow that is not told looks again at the end of its wait.
func (w *Worker) Notify(ctx context.Context, tenant platform.TenantID, body []byte,
	signature string) (payments.Delivery, error) {
	d, err := w.payments.Notify(ctx, tenant, body, signature)
	if err != nil || d.Outcome != payments.Applied {
		return d, err
	}
	// A repeat sends again (the first delivery may have stopped before sending): the key makes
	// the message arrive once. Tenant and payment make it unique, the provider's id being the
	// tenant's own.
	id := payments.WorkflowID(tenant, d.Payment)
	if err := dbos.Send(dbos.From(w.dbos, ctx), id, d.Event, payments.Topic,
		dbos.WithIdempotencyKey(id+":"+d.Event)); err != nil {
		w.cfg.Logger.WarnContext(ctx, "payflow: the payment's workflow was not woken",
			"workflow", id, "error", err)
	}
	return d, nil
}

// found is what a step found, as DBOS records it: the state (none when it could not be read),
// whether the step moved it, and, of a payment, the work item of the next step (payments.WorkItem
// says what of the payment that puts in DBOS's tables, which have no row-level security).
type found struct {
	Status string
	Final  bool
	Moved  bool
	// Left is of the payment window, as of the step's last read of the payment: a wait cut short
	// for it ends late by at most that step's duration.
	Left time.Duration
	Item *payments.WorkItem `json:",omitempty"`
}

// attempting is one step at what a workflow is about, after the one that found last (the zero
// found before the first). A step that fails is a result like any other (the next one repeats
// it): an error ends the workflow, for what does not exist.
type attempting func(ctx context.Context, last found) (found, error)

// runOfMoves bounds the attempts of a payment's step. A step makes the next attempt only after one
// that moved the payment to a state whose call is due at once (authorized: secure, capturing:
// capture), and each state is entered once, so no step needs more than three; were one to, the
// workflow would go on after its shortest wait.
const runOfMoves = 3

// payment is the workflow of a payment, refund that of a refund, payout that of a payout.
func (w *Worker) payment(ctx dbos.Context, in payments.WorkflowInput) (payments.Status, error) {
	status, err := w.run(ctx, in.Version, payments.WorkflowInputVersion,
		fmt.Sprintf("payment %v of tenant %d", in.Payment, in.Tenant), w.paying(in))
	return payments.Status(status), err
}

func (w *Worker) refund(ctx dbos.Context,
	in payments.RefundWorkflowInput) (payments.RefundStatus, error) {
	status, err := w.run(ctx, in.Version, payments.WorkflowInputVersion,
		fmt.Sprintf("refund %v of tenant %d", in.Refund, in.Tenant), w.refunding(in))
	return payments.RefundStatus(status), err
}

func (w *Worker) payout(ctx dbos.Context,
	in ledger.PayoutWorkflowInput) (ledger.PayoutStatus, error) {
	status, err := w.run(ctx, in.Version, payments.WorkflowInputVersion,
		fmt.Sprintf("payout %v of tenant %d", in.Payout, in.Tenant), w.payingOut(in))
	return ledger.PayoutStatus(status), err
}

// run is the loop of a workflow: steps, each of which goes as far as it can without waiting, and a
// durable wait after each, until what the workflow is about is final. It must be deterministic: it
// branches on what its steps recorded only. The waits after a step that moved it start again from
// the shortest. A payment, a refund and a payout change state a bounded number of times, so the
// steps that wait are what Attempts bounds.
func (w *Worker) run(ctx dbos.Context, input, want int, what string,
	try attempting) (string, error) {
	if input != want {
		return "", fmt.Errorf("payflow: input of version %d, not %d", input, want)
	}
	idle := 0
	var at found
	for range w.cfg.Attempts {
		last := at
		var err error
		at, err = dbos.RunAsStep(ctx, func(ctx context.Context) (found, error) {
			return w.attempt(ctx, try, last)
		}, dbos.WithStepName(stepName))
		switch {
		case err != nil:
			return "", err
		case at.Final:
			return at.Status, nil
		case at.Moved:
			idle = 0
		}
		_, err = dbos.Recv[string](ctx, payments.Topic, w.cfg.wait(idle, at.Left))
		if err != nil && !errors.Is(err, dbos.ErrTimeout) {
			return "", err
		}
		idle++
	}
	return "", fmt.Errorf("payflow: %s is not final after %d attempts", what, w.cfg.Attempts)
}

// attempt is a step of a workflow: try, in its turn.
func (w *Worker) attempt(ctx context.Context, try attempting, last found) (found, error) {
	// A shutdown ends the wait for a turn: DBOS records nothing of a step so interrupted, and the
	// next worker makes it.
	select {
	case w.turns <- struct{}{}:
		defer func() { <-w.turns }()
	case <-ctx.Done():
		return found{}, ctx.Err()
	}
	return try(ctx, last)
}

// within is ctx bounded for one attempt.
func (w *Worker) within(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, w.cfg.AttemptTimeout)
}

// paying is a step of a payment: app.Payments.Attempt, from the work item the last step left (or
// app.Payments.Begin's until there is one), and again from the item each attempt returns while the
// payment moves to a call that is due at once (secure, capture), so that a step ends final or
// waiting. DBOS records the last item only: a step interrupted anywhere is made again from its
// start, the first step by reading the payment again (Begin), any other from the item the step
// before recorded, whose calls are asked again (under their keys, but for retrieve, which asks
// nothing) and whose moves the database finds made (no news), so the step goes on from where the
// payment stands. An item the application did not seal ends the
// workflow (payments.ErrForged): nothing it says is asked.
func (w *Worker) paying(in payments.WorkflowInput) attempting {
	return func(ctx context.Context, last found) (found, error) {
		item := last.Item
		if item == nil {
			bounded, cancel := w.within(ctx)
			begun, err := w.payments.Begin(bounded, in.Tenant, in.Payment)
			cancel()
			if err != nil {
				return found{}, w.unadvanced(ctx, in, err) // not read: the next step begins again
			}
			item = &begun
		}
		from := item.Seq
		for range runOfMoves {
			if item.Tenant != in.Tenant || item.Payment != in.Payment {
				// sealed, and of another payment than the workflow's: not this workflow's own
				return found{}, fmt.Errorf("payflow: %w: the workflow of payment %v of tenant %d "+
					"has the item of %v of %d", payments.ErrForged, in.Payment, in.Tenant,
					item.Payment, item.Tenant)
			}
			bounded, cancel := w.within(ctx)
			next, err := w.payments.Attempt(bounded, *item)
			cancel()
			if err := w.unadvanced(ctx, in, err); err != nil {
				return found{}, err
			}
			moved := next.Seq > item.Seq
			item = &next
			// Anything else waits: for the provider (retrieve), for time or a notification, or
			// is final (none).
			due := next.Call == payments.CallSecure || next.Call == payments.CallCapture
			if err != nil || !moved || !due {
				break
			}
		}
		return found{Status: string(item.Status), Final: item.Status.Final(),
			Moved: item.Seq > from, Left: item.Left(time.Now()), Item: item}, nil
	}
}

// unadvanced is the error that ends the workflow of a payment an attempt failed with (there is no
// such payment, or its item is forged), nil for any other, which it logs: the next attempt makes
// that one again.
func (w *Worker) unadvanced(ctx context.Context, in payments.WorkflowInput, err error) error {
	switch {
	case err == nil:
	case errors.Is(err, app.ErrNotFound):
		return fmt.Errorf("payflow: tenant %d has no payment %v: %w", in.Tenant, in.Payment, err)
	case errors.Is(err, payments.ErrForged):
		return fmt.Errorf("payflow: %w", err)
	default:
		w.cfg.Logger.WarnContext(ctx, "payflow: the payment was not advanced",
			"tenant", in.Tenant, "payment", in.Payment, "error", err)
	}
	return nil
}

// refunding is an attempt at a refund: app.Payments.AdvanceRefund.
func (w *Worker) refunding(in payments.RefundWorkflowInput) attempting {
	return func(ctx context.Context, _ found) (found, error) {
		bounded, cancel := w.within(ctx)
		defer cancel()
		r, err := w.payments.AdvanceRefund(bounded, in.Tenant, in.Refund)
		if errors.Is(err, app.ErrNotFound) {
			return found{}, fmt.Errorf("payflow: tenant %d has no refund %v: %w", in.Tenant,
				in.Refund, err)
		}
		if err != nil {
			w.cfg.Logger.WarnContext(ctx, "payflow: the refund was not advanced",
				"tenant", in.Tenant, "refund", in.Refund, "error", err)
		}
		if r.Status == "" {
			return found{}, nil
		}
		return found{Status: string(r.Status), Final: r.Status.Final()}, nil
	}
}

// payingOut is an attempt at a payout: app.Payments.AdvancePayout. A payout the provider refused is
// logged at Error: the seller is still owed and a later run tries again, but one whose payouts keep
// failing needs a person.
func (w *Worker) payingOut(in ledger.PayoutWorkflowInput) attempting {
	return func(ctx context.Context, _ found) (found, error) {
		bounded, cancel := w.within(ctx)
		defer cancel()
		out, err := w.payments.AdvancePayout(bounded, in.Tenant, in.Payout)
		if errors.Is(err, app.ErrNotFound) {
			return found{}, fmt.Errorf("payflow: tenant %d has no payout %v: %w", in.Tenant,
				in.Payout, err)
		}
		if err != nil {
			w.cfg.Logger.WarnContext(ctx, "payflow: the payout was not advanced",
				"tenant", in.Tenant, "payout", in.Payout, "error", err)
		}
		if out.Status == ledger.PayoutFailed {
			w.cfg.Logger.ErrorContext(ctx, "payflow: a payout failed", "tenant", in.Tenant,
				"payout", in.Payout, "seller", out.Seller, "amount", out.Amount)
		}
		if out.Status == "" {
			return found{}, nil
		}
		return found{Status: string(out.Status), Final: out.Status.Final()}, nil
	}
}
