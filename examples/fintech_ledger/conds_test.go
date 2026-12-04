package fintech_ledger

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

var errCondHolds = errors.New("the condition holds")

// The conditions the ledger declares on GetAccount are decided by the database on the row the pipeline read:
// the same answer on the sequential path and on the single-round-trip (wire) path.
func TestLedgerAccountConditions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cases := []struct {
		name string
		id   int64
		cond func(GetAccountConds) runtime.PipelineCond
		want bool
	}{
		{"Frozen on a frozen account", 2, GetAccountConds.Frozen, true},
		{"Frozen on an active account", 1, GetAccountConds.Frozen, false},
		{"Covers: enough", 1, func(w GetAccountConds) runtime.PipelineCond { return w.Covers(1000) }, true},
		{"Covers: one cent short", 1, func(w GetAccountConds) runtime.PipelineCond { return w.Covers(1001) }, false},
		{"CanDebit", 1, func(w GetAccountConds) runtime.PipelineCond { return w.CanDebit("USD", 500) }, true},
		{"CanDebit: wrong currency", 1, func(w GetAccountConds) runtime.PipelineCond { return w.CanDebit("EUR", 500) }, false},
		{"CanDebit: frozen", 2, func(w GetAccountConds) runtime.PipelineCond { return w.CanDebit("EUR", 1) }, false},
		{"CanCredit", 1, func(w GetAccountConds) runtime.PipelineCond { return w.CanCredit("USD", 500) }, true},
		{"CanCredit: would overflow", 3, func(w GetAccountConds) runtime.PipelineCond { return w.CanCredit("USD", 11) }, false},
		{"CanCredit: exactly fits", 3, func(w GetAccountConds) runtime.PipelineCond { return w.CanCredit("USD", 10) }, true},
		{"a missing account holds nothing", 99, GetAccountConds.Frozen, false},
		{"a missing account: Not of a condition", 99, func(w GetAccountConds) runtime.PipelineCond { return w.Frozen().Not() }, true},
	}
	for _, mode := range []struct {
		name string
		open func(*testing.T) *sql.DB
	}{
		{"seq", func(t *testing.T) *sql.DB { return openSeqSQLiteDB(t, ":memory:") }},
		{"wire", func(t *testing.T) *sql.DB { return newSQLiteWireDB(t, ":memory:") }},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			db := mode.open(t)
			defer func() { _ = db.Close() }()
			if _, err := db.ExecContext(ctx, SchemaDDL); err != nil {
				t.Fatal(err)
			}
			for _, a := range []struct {
				id       int64
				currency string
				balance  int64
				status   string
			}{
				{1, "USD", 1000, "active"},
				{2, "EUR", 50, "frozen"},
				{3, "USD", math.MaxInt64 - 10, "active"},
			} {
				if _, err := db.ExecContext(ctx, `INSERT INTO accounts (org_id, id, currency, balance_cents, status) VALUES (1, ?, ?, ?, ?)`,
					a.id, a.currency, a.balance, a.status); err != nil {
					t.Fatal(err)
				}
			}
			q := New(db)
			defer func() { _ = q.Close() }()
			for _, c := range cases {
				p := q.Pipeline(ctx)
				fut := p.GetAccount(1, c.id)
				p.If(c.cond(GetAccountWhere(fut)), func(p *Pipeline) { p.Abort(errCondHolds) })
				err := p.Flush()
				if err != nil && !errors.Is(err, errCondHolds) {
					t.Fatalf("%s: %v", c.name, err)
				}
				if holds := errors.Is(err, errCondHolds); holds != c.want {
					t.Errorf("%s: holds = %v, want %v", c.name, holds, c.want)
				}
			}
		})
	}
}
