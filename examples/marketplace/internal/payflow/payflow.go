// Package payflow runs the durable workflow that takes the money of every order, on DBOS.
//
// A checkout enqueues one workflow per order in its own transaction (payments.Ops.HandOver). The
// workflow calls app.Payments.Advance until the payment is final, waiting between attempts that do
// not move it, a notification of the provider ending a wait (Worker.Notify). All it concludes is in
// the application's tables: DBOS records which attempts were made and what state each found, so
// that a workflow interrupted anywhere continues in the next worker of the same executor id. An
// attempt that was under way is made again: that Advance is safe to repeat, with the provider's
// idempotency keys, is what makes the workflow safe.
//
// A workflow may never finish its payment: it gives up, DBOS marks it failed, or its executor id is
// retired. So a worker given the control plane's database also reconciles (Config.Control), on a
// timer of its own and not as a DBOS workflow, which would share the fate of what it backs up.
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

	// reconcilePage is how many rows reconciliation reads at a time.
	reconcilePage = 100

	// shutdownWait bounds each stage of Close (DBOS waits up to it for each of its parts).
	shutdownWait = 30 * time.Second
)

// Payments is what a worker drives: app.Payments.
type Payments interface {
	Advance(ctx context.Context, tenant platform.TenantID,
		id platform.PublicID) (payments.Intent, error)
	Notify(ctx context.Context, tenant platform.TenantID, body []byte,
		signature string) (payments.Delivery, error)
	Reconcile(ctx context.Context, control *platform.DB, r app.Reconciliation,
		found func(app.Finding)) (app.Tally, error)
}

// Config tunes a worker. A zero field takes its default, except ExecutorID.
type Config struct {
	// ExecutorID names this worker among those of the database, and must be the same when it starts
	// again: what it was running when it stopped is recovered by the next worker of that name.
	ExecutorID string
	// Poll is how often the queue is looked at for new workflows (1s).
	Poll time.Duration
	// RetryFirst and RetryMax are the wait after an attempt that did not move the payment: it
	// doubles from the first (1s) to at most the second (15m), and ends early when the payment
	// window does, or when a notification arrives.
	RetryFirst, RetryMax time.Duration
	// Attempts bounds the workflow (500, about five days of waits): past it the workflow ends in
	// error and the payment stays where it is, for reconciliation.
	Attempts int
	// AttemptTimeout bounds one attempt, the provider's calls included (30s), not the wait for its
	// turn.
	AttemptTimeout time.Duration
	// Concurrency bounds the attempts under way at a time (1000). A waiting workflow takes none of
	// it, and nothing here bounds how many wait: each open payment is held in memory.
	Concurrency int
	// Control is the control plane's database (platform.RoleOperator). With one the worker
	// reconciles (app.Payments.Reconcile): as it starts and every ReconcileEvery (5m) it takes on
	// the payments of every marketplace that are not final Grace (15m) after their window, one at a
	// time beside Concurrency, and logs what remains, at Error what needs a person. Any number of
	// workers may and at least one must, or what a workflow does not finish stays open.
	Control               *platform.DB
	ReconcileEvery, Grace time.Duration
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
		{&c.Grace, 15 * time.Minute}} {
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

// wait is how long to wait after the idle-th attempt in a row that did not move the payment, whose
// window ends in left (not positive: it has).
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

// Worker runs payment workflows until closed.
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
	dbos.RegisterWorkflow(d, w.run, dbos.WithWorkflowName(payments.WorkflowName))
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

// reconcile makes a pass at once, then one every ReconcileEvery, until ctx ends.
func (w *Worker) reconcile(ctx context.Context) {
	tick := time.NewTicker(w.cfg.ReconcileEvery)
	defer tick.Stop()
	how := app.Reconciliation{Grace: w.cfg.Grace, Attempt: w.cfg.AttemptTimeout,
		Page: reconcilePage}
	report := func(f app.Finding) {
		level, what := slog.LevelWarn, "payflow: a payment is not ended"
		if f.NeedsPerson() {
			level, what = slog.LevelError, "payflow: a payment needs a person"
		}
		w.cfg.Logger.Log(ctx, level, what, "tenant", f.Tenant, "payment", f.Payment,
			"status", f.Status, "provider", f.Provider, "event", f.Event, "reason", f.Err)
	}
	for {
		tally, err := w.payments.Reconcile(ctx, w.cfg.Control, how, report)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			w.cfg.Logger.ErrorContext(ctx, "payflow: reconciliation failed", "error", err)
		case tally != app.Tally{}:
			w.cfg.Logger.InfoContext(ctx, "payflow: reconciled", "ended", tally.Ended,
				"open", tally.Open, "disputed", tally.Disputed)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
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

// found is what an attempt found, as DBOS records it: nothing but the state, as its tables have no
// row-level security.
type found struct {
	Status  payments.Status
	Version int // 0: the payment could not be read
	// Left is of the payment window, as of the attempt's last read of the payment: a wait cut
	// short for it ends late by at most that attempt's duration.
	Left time.Duration
}

// run is the workflow. It must be deterministic: it branches on what its steps recorded only. A
// payment changes state a bounded number of times, so the attempts that wait are what Attempts
// bounds.
func (w *Worker) run(ctx dbos.Context, in payments.WorkflowInput) (payments.Status, error) {
	if in.Version != payments.WorkflowInputVersion {
		return "", fmt.Errorf("payflow: input of version %d, not %d", in.Version,
			payments.WorkflowInputVersion)
	}
	version, idle := 1, 0 // a payment is opened at version 1
	for range w.cfg.Attempts {
		at, err := dbos.RunAsStep(ctx, func(ctx context.Context) (found, error) {
			return w.attempt(ctx, in)
		}, dbos.WithStepName(stepName))
		switch {
		case err != nil:
			return "", err
		case at.Status.Final():
			return at.Status, nil
		case at.Version > version: // it moved: what comes next is due now
			version, idle = at.Version, 0
			continue
		}
		_, err = dbos.Recv[string](ctx, payments.Topic, w.cfg.wait(idle, at.Left))
		if err != nil && !errors.Is(err, dbos.ErrTimeout) {
			return "", err
		}
		idle++
	}
	return "", fmt.Errorf("payflow: payment %v of tenant %d is not final after %d attempts",
		in.Payment, in.Tenant, w.cfg.Attempts)
}

// attempt is the one step: Advance. An attempt that fails is a result like any other (the next one
// repeats it), so that the workflow ends in error only for a payment that does not exist.
func (w *Worker) attempt(ctx context.Context, in payments.WorkflowInput) (found, error) {
	// A shutdown ends the wait for a turn: DBOS records nothing of a step so interrupted, and the
	// next worker makes it.
	select {
	case w.turns <- struct{}{}:
		defer func() { <-w.turns }()
	case <-ctx.Done():
		return found{}, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(ctx, w.cfg.AttemptTimeout)
	defer cancel()
	intent, err := w.payments.Advance(ctx, in.Tenant, in.Payment)
	if errors.Is(err, app.ErrNotFound) {
		return found{}, fmt.Errorf("payflow: tenant %d has no payment %v: %w", in.Tenant,
			in.Payment, err)
	}
	if err != nil {
		w.cfg.Logger.WarnContext(ctx, "payflow: the payment was not advanced",
			"tenant", in.Tenant, "payment", in.Payment, "error", err)
	}
	if intent.Version == 0 {
		return found{}, nil
	}
	return found{Status: intent.Status, Version: intent.Version, Left: intent.Left}, nil
}
