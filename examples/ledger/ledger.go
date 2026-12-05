//go:generate go run ../../cmd/sqlgen -config sqlgen.yaml

// Package ledger is an example of sqlgen: a small ledger that moves money between accounts
// without ever losing or inventing any. The SQL is in sqlgen.yaml, the tables in schema.sql, and
// this file decides what runs in which transaction.
package ledger

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"

	"github.com/CAFxX/sqlgen/runtime"
)

// SchemaDDL creates the ledger's tables.
//
//go:embed schema.sql
var SchemaDDL string

var (
	ErrInvalidTransfer = errors.New("ledger: a transfer needs a key, two accounts, an amount > 0")
	ErrFrozen          = errors.New("ledger: account is frozen")
	// ErrKeyUsed reports a replay: the ledger has already decided a submission under this key of
	// the organization, by moving the money or by refusing it.
	ErrKeyUsed = errors.New("ledger: this idempotency key has already been used")
)

// Service is the ledger of one database. Make one per *sql.DB: it caches prepared statements.
type Service struct{ q *Queries }

func NewService(db *sql.DB) *Service { return &Service{q: New(db)} }

// Close releases the cached statements. The *sql.DB stays open.
func (s *Service) Close() error { return s.q.Close() }

// OpenAccount creates an active account with an opening balance, which cannot be negative.
func (s *Service) OpenAccount(ctx context.Context, orgID, id, balanceCents int64) error {
	_, err := s.q.InsertAccount(ctx, orgID, id, balanceCents)
	return err
}

// Account returns one account, or sql.ErrNoRows.
func (s *Service) Account(ctx context.Context, orgID, id int64) (Account, error) {
	return s.q.GetAccount(ctx, orgID, id)
}

// Freeze stops all movements into and out of an account.
func (s *Service) Freeze(ctx context.Context, orgID, id int64) error {
	p := s.q.Pipeline(ctx)
	p.SetFrozen(orgID, id).AssertRows(1) // an unknown account is an error, not a silent no-op
	return p.Flush()
}

// Transfer is a movement of money between two accounts of one organization.
type Transfer struct {
	Key         string // idempotency key: the ledger decides it once per organization
	OrgID       int64
	From, To    int64
	AmountCents int64
}

func (t Transfer) validate() error {
	if t.Key == "" || t.AmountCents <= 0 || t.From == t.To {
		return ErrInvalidTransfer
	}
	return nil
}

func (t Transfer) claim() ClaimTransferParams {
	return ClaimTransferParams{
		OrgID: t.OrgID, Key: t.Key, SenderID: t.From, ReceiverID: t.To, AmountCents: t.AmountCents,
	}
}

// Transfer moves the money in one transaction. It reports false, and records the refusal, when
// the sender's balance does not cover the amount. Either way the key is spent: submitting it
// again is ErrKeyUsed, whatever has changed since. A frozen account on either side is ErrFrozen.
// A submission that fails is rolled back and leaves the key as it was. After
// runtime.ErrCommitOutcomeUnknown, submit again: ErrKeyUsed says the key has been decided, by
// the first attempt if the key is this request's alone.
func (s *Service) Transfer(ctx context.Context, t Transfer) (moved bool, err error) {
	if err := t.validate(); err != nil {
		return false, err
	}
	var chain *runtime.IfChain[*Pipeline]
	// PipelineTx runs a whole transaction that is described up front: the function only queues,
	// and the choices between statements are conditions the transaction evaluates as it runs.
	err = s.q.PipelineTx(ctx, nil, func(p *Pipeline) error {
		claim := p.ClaimTransfer(t.claim()) // first: of concurrent submissions, one gets the key
		// A missing account fails the transaction.
		from := p.GetAccount(t.OrgID, t.From).AssertFound()
		to := p.GetAccount(t.OrgID, t.To).AssertFound()
		sender, receiver := GetAccountWhere(from), GetAccountWhere(to)

		chain = p.If(claim.NotFound(), func(p *Pipeline) {
			p.Abort(ErrKeyUsed) // rolls everything back; PipelineTx returns ErrKeyUsed
		}).ElseIf(sender.Frozen().Or(receiver.Frozen()), func(p *Pipeline) {
			p.Abort(ErrFrozen)
		}).ElseIf(sender.Covers(t.AmountCents), func(p *Pipeline) {
			queueMove(p, t)
		}).Else(func(p *Pipeline) {
			p.RefuseTransfer(t.OrgID, t.Key).AssertRows(1)
		})
		return nil
	}, runtime.WithTxRetry(runtime.DefaultRetryPolicy())) // serialization failures and deadlocks
	if err != nil {
		return false, err
	}
	return chain.Taken(2), nil // the arm that moves the money
}

// Sweep moves the whole balance of one account into another and returns the amount moved. A
// key that was used before is ErrKeyUsed. A sweep that finds nothing to move spends its key too:
// submitting it again must not take what has arrived since.
func (s *Service) Sweep(ctx context.Context, orgID, from, to int64, key string) (int64, error) {
	if key == "" || from == to {
		return 0, ErrInvalidTransfer
	}
	t := Transfer{Key: key, OrgID: orgID, From: from, To: to}
	// InTx is for a transaction with Go code between its statements: read, decide, write. The
	// callback's q is bound to the transaction, which commits when the callback returns nil.
	err := s.q.InTx(ctx, nil, func(q *Queries) error {
		account, err := q.GetAccount(ctx, orgID, from)
		if err != nil {
			return err
		}
		t.AmountCents = account.BalanceCents
		p := q.Pipeline(ctx)
		p.If(p.ClaimTransfer(t.claim()).NotFound(), func(p *Pipeline) { p.Abort(ErrKeyUsed) })
		if t.AmountCents > 0 {
			// No frozen or overflow check here: the guards of the writes refuse those.
			queueMove(p, t)
		}
		return p.Flush()
	}, runtime.WithTxRetry(runtime.DefaultRetryPolicy()))
	if err != nil {
		return 0, err
	}
	return t.AmountCents, nil
}

// queueMove queues the two writes of a movement. Each must change exactly one row.
func queueMove(p *Pipeline, t Transfer) {
	p.Debit(DebitParams{OrgID: t.OrgID, ID: t.From, AmountCents: t.AmountCents}).AssertRows(1)
	p.Credit(CreditParams{OrgID: t.OrgID, ID: t.To, AmountCents: t.AmountCents}).AssertRows(1)
}
