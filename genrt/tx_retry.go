package genrt

// Managed transactions (InTx, PipelineTx): their options and the retry policy.

import (
	"context"
	"database/sql"
	"math/rand/v2"
	"time"
)

// TxRetryPolicy configures automatic exponential-backoff retries on transient transaction conflicts.
type TxRetryPolicy struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

// DefaultRetryPolicy returns the standard production retry policy for serialization/deadlock errors.
func DefaultRetryPolicy() TxRetryPolicy {
	return TxRetryPolicy{
		MaxRetries: 5,
		BaseDelay:  2 * time.Millisecond,
		MaxDelay:   100 * time.Millisecond,
	}
}

// txCfg holds transaction execution options. It is passed by value, so that applying options allocates
// nothing.
type txCfg struct {
	RetryPolicy TxRetryPolicy
	isolation   sql.IsolationLevel
	set, twice  txOptionSet
}

// txOptionSet says which options were given.
type txOptionSet uint8

const (
	txOptionRetry txOptionSet = 1 << iota
	txOptionIsolation
	txOptionReadOnly
)

func (c txCfg) with(o txOptionSet) txCfg {
	c.twice |= c.set & o
	c.set |= o
	return c
}

// TxOption configures InTx and PipelineTx execution. Each option may be given once.
type TxOption func(txCfg) txCfg

// WithTxRetry enables automatic retries with exponential backoff and full jitter according to policy.
func WithTxRetry(policy TxRetryPolicy) TxOption {
	return func(cfg txCfg) txCfg {
		cfg.RetryPolicy = policy
		return cfg.with(txOptionRetry)
	}
}

// TxIsolation is sqlgen.Isolation: the isolation level of the transaction.
func TxIsolation(level sql.IsolationLevel) TxOption {
	return func(cfg txCfg) txCfg {
		cfg.isolation = level
		return cfg.with(txOptionIsolation)
	}
}

// TxReadOnly is sqlgen.ReadOnly: a read-only transaction.
func TxReadOnly() TxOption {
	return func(cfg txCfg) txCfg { return cfg.with(txOptionReadOnly) }
}

// txOptions returns the options to begin the transaction with: given (the *sql.TxOptions of the generated
// InTx and PipelineTx), or what Isolation and ReadOnly ask for, nil for neither. Both at once are refused.
func (c txCfg) txOptions(given *sql.TxOptions) (*sql.TxOptions, error) {
	if c.set&(txOptionIsolation|txOptionReadOnly) == 0 {
		return given, nil
	}
	if given != nil {
		return nil, invalidArgument("both a *sql.TxOptions and a sqlgen.Isolation or sqlgen.ReadOnly option were passed; use the options")
	}
	return &sql.TxOptions{Isolation: c.isolation, ReadOnly: c.set&txOptionReadOnly != 0}, nil
}

// joinedTxOptions refuses transaction options for work that joins a transaction somebody else began: the
// isolation level and the read-only mode of that transaction are fixed, so asking for others would be ignored.
// (A retry policy is accepted and not used: the outermost scope owns the retries.)
func joinedTxOptions(txOpts *sql.TxOptions) error {
	if txOpts != nil {
		return invalidArgument("transaction options (isolation level, read-only) were passed to InTx or PipelineTx on a view that already runs in a transaction; they are fixed by the transaction's owner, so pass nil")
	}
	return nil
}

// RunTxWithRetry executes attemptFn inside a transaction managed by db, applying opts (such as WithTxRetry), for
// the statements of cache (whose observer, if any, is told about each attempt).
// With a non-nil existingTxCache the attempt is a nested transaction of that one (a savepoint; nested.go): no
// retry, no commit, and a failure undoes the attempt's work only. A transaction, nested or not, that can only
// be rolled back is never kept, whatever attemptFn returns.
func RunTxWithRetry(
	ctx context.Context,
	db *sql.DB,
	cache *StmtCache,
	existingTxCache *TxStmtCache,
	txOpts *sql.TxOptions,
	opts []TxOption,
	attemptFn func(txCache *TxStmtCache) error,
) error {
	cfg, txOpts, err := txSettings(txOpts, opts)
	if err != nil {
		return err
	}
	if existingTxCache != nil {
		if err := joinedTxOptions(txOpts); err != nil {
			return err
		}
		return existingTxCache.nest(ctx, nestScope, attemptFn)
	}
	return runManaged(ctx, db, cache, txOpts, cfg.RetryPolicy, newRegisteredTxStmtCache, attemptFn)
}

// runManaged runs attemptFn in a transaction of db that it begins, commits and rolls back, with the scope
// newScope makes for it, again under policy when the database asks for it. Each attempt is a unit of cache's
// observer, if it has one: the units run in the transaction are part of its Trace, which ends once the
// transaction did. Once attemptFn returned, or left
// by panicking, the scope admits nothing more, and what it had admitted (a statement or a pipeline run of a
// goroutine attemptFn did not wait for) is waited for before the scope is read and the transaction ends.
func runManaged(
	ctx context.Context,
	db *sql.DB,
	cache *StmtCache,
	txOpts *sql.TxOptions,
	policy TxRetryPolicy,
	newScope func(*sql.Tx) *TxStmtCache,
	attemptFn func(txCache *TxStmtCache) error,
) error {
	attempt := 0
	return retryTx(ctx, policy, func() (failure attemptFailure) {
		attempt++
		var u *unit // the attempt's Trace, when observed
		uctx := ctx // the context of the attempt's own statements: BEGIN, COMMIT, ROLLBACK
		if observing.Load() {
			if obs := cache.observerOf(); obs != nil {
				u = newUnit(TraceInTx, obs, nil)
				u.t.Attempt = attempt
				uctx = u.in(ctx)
			}
		}
		tx, err := db.BeginTx(uctx, txOpts)
		if err != nil {
			u.end(err)
			return attemptFailure{err: err, own: []error{err}}
		}
		tc := newScope(tx)
		tc.scope.root().trace = u
		returned := false
		defer func() {
			if !returned { // attemptFn panicked (or Goexit)
				_ = tc.scope.close(ctx)
			}
			tc.end()
			if !returned {
				if u != nil {
					trackTx(uctx, db, tx)
				}
				_ = tx.Rollback()
				u.endTx(TxRolledBack, errUnitPanicked) // the panic goes on
				return
			}
			u.endTx(txOutcomeOf(failure.err, failure.duringCommit), failure.err) // once the transaction ended
		}()
		err = attemptFn(tc)
		unfinished := tc.scope.close(ctx)
		if err == nil {
			err = unfinished
		}
		if err == nil {
			err = tc.refusal() // attemptFn swallowed what doomed the transaction
		}
		if err == nil {
			err = ctx.Err() // no COMMIT is sent: not a failure of one
		}
		returned = true
		if u != nil {
			trackTx(uctx, db, tx) // the turn of the COMMIT or ROLLBACK is the transaction's
		}
		if err != nil {
			_ = tx.Rollback()
			return attemptFailure{err: err, own: tc.scope.ownErrors()}
		}
		if err = tx.Commit(); err != nil {
			return attemptFailure{err: commitFailure(err), duringCommit: true, own: []error{err}}
		}
		return attemptFailure{}
	})
}

// RunPipelineTx implements PipelineTx. build queues the operations on the pipeline it is given; the
// runtime then executes them in one transaction, retrying the whole attempt (build included) under
// WithTxRetry. When the pooled connection is a wire.TxPipeliner the attempt costs a single network
// round-trip, BEGIN and COMMIT included; otherwise it is BeginTx, the portable execution of the queued
// operations, Commit. When existingTxCache is non-nil the pipeline runs as a nested transaction of that one (a
// savepoint; no retry, no commit): a failure undoes its work only.
func RunPipelineTx(
	ctx context.Context,
	db *sql.DB,
	cache *StmtCache,
	existingTxCache *TxStmtCache,
	usePrepared bool,
	engine Engine,
	txOpts *sql.TxOptions,
	opts []TxOption,
	build func(p *Pipeline) error,
) error {
	cfg, txOpts, err := txSettings(txOpts, opts)
	if err != nil {
		return err
	}
	if existingTxCache != nil {
		if err := joinedTxOptions(txOpts); err != nil {
			return err
		}
		return existingTxCache.nest(ctx, nestRun, func(tc *TxStmtCache) error {
			p := NewPipeline(ctx, db, cache, tc, usePrepared, engine)
			p.trace.tx = true
			if err := p.buildWith(build); err != nil {
				return err
			}
			return p.flush() // admitted with the nested transaction: one run, which completes
		})
	}
	attempt := 0
	return retryTx(ctx, cfg.RetryPolicy, func() attemptFailure {
		attempt++
		p := NewPipeline(ctx, db, cache, nil, usePrepared, engine)
		p.ownsTx = true
		p.txOpts = txOpts
		p.trace.tx, p.trace.attempt = true, attempt
		if err := p.buildWith(build); err != nil {
			return attemptFailure{err: err}
		}
		failure := attemptFailure{err: p.run()}
		failure.duringCommit = p.atCommit
		if p.dbErr != nil {
			failure.own = []error{p.dbErr}
		}
		return failure
	})
}

// buildWith runs build over p. A build that fails, or does not return, leaves p expired: nothing it queued is
// sent, and anything queued on it afterwards fails with ErrPipelineRan.
func (p *Pipeline) buildWith(build func(p *Pipeline) error) (err error) {
	returned := false
	defer func() {
		if !returned {
			p.finish(errDidNotReturn)
		}
	}()
	err = build(p)
	returned = true
	if err != nil {
		p.finish(err)
	}
	return err
}

// txSettings applies opts, which must each be non-nil and given once, and returns them with the options to
// begin the transaction with (txCfg.txOptions).
func txSettings(given *sql.TxOptions, opts []TxOption) (txCfg, *sql.TxOptions, error) {
	cfg, err := txConfig(opts)
	if err != nil {
		return cfg, nil, err
	}
	txOpts, err := cfg.txOptions(given)
	return cfg, txOpts, err
}

func txConfig(opts []TxOption) (txCfg, error) {
	var cfg txCfg
	for _, opt := range opts {
		if opt == nil {
			return cfg, invalidArgument("a nil transaction option was passed")
		}
		cfg = opt(cfg)
	}
	switch {
	case cfg.twice&txOptionRetry != 0:
		return cfg, invalidArgument("the transaction option WithTxRetry was passed twice")
	case cfg.twice&txOptionIsolation != 0:
		return cfg, invalidArgument("the transaction option Isolation was passed twice")
	case cfg.twice&txOptionReadOnly != 0:
		return cfg, invalidArgument("the transaction option ReadOnly was passed twice")
	}
	return cfg, nil
}

// attemptFailure is how a transaction attempt ended; err is nil when it succeeded.
type attemptFailure struct {
	err          error
	duringCommit bool    // a dropped connection there leaves the outcome unknown
	own          []error // what the attempt's own database calls returned
}

// retryTx runs attempt until it succeeds, fails permanently, or policy.MaxRetries is exhausted, sleeping
// an exponentially growing, fully jittered delay between attempts. retryableAttempt decides which failures
// the database itself asks to be run again.
func retryTx(ctx context.Context, policy TxRetryPolicy, attempt func() attemptFailure) error {
	for n := 0; ; n++ {
		f := attempt()
		err := f.err
		if err == nil {
			return nil
		}
		if n >= policy.MaxRetries || !retryableAttempt(err, f.duringCommit, f.own) && (f.duringCommit || neverRetried(err) || !describedAnew(ctx, err)) {
			return err
		}
		base := policy.BaseDelay
		if base <= 0 {
			base = 2 * time.Millisecond
		}
		maxD := policy.MaxDelay
		if maxD <= 0 {
			maxD = 100 * time.Millisecond
		}
		shift := n
		if shift > 20 {
			shift = 20
		}
		ceil := base << shift
		if ceil > maxD || ceil <= 0 {
			ceil = maxD
		}
		sleepDur := time.Duration(rand.Int64N(int64(ceil) + 1))
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
