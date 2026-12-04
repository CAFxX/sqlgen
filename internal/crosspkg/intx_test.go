package crosspkg_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/runtime"
)

type transient struct{}

func (transient) Error() string    { return "forced serialization failure" }
func (transient) SQLState() string { return "40001" }

// Two packages share one retried transaction scope: a's InTx owns it, b joins it with WithTx on a's Tx. The
// plain methods of both and a pipeline flushed inside run in that transaction, a retryable failure re-runs
// the whole callback in a new transaction (the first attempt's writes are gone, nothing is done twice), and an
// InTx of the joining package neither starts a transaction nor retries.
func TestPackagesShareOneRetriedInTx(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa, qb := a.New(db), b.New(db)
	ctx := context.Background()
	if qa.Tx() != nil || qb.Tx() != nil {
		t.Fatal("Tx of a *Queries that is not in a transaction must be nil")
	}
	attempts, inner := 0, 0
	err := qa.InTx(ctx, nil, func(o *a.Queries) error {
		attempts++
		tx := o.Tx()
		if tx == nil || o.WithTx(tx).Tx() != tx {
			t.Error("Tx of the InTx callback's *Queries is not the scope's transaction")
		}
		other := qb.WithTx(tx)
		defer other.Close()
		if other.Tx() != tx {
			t.Error("Tx of a joined view is not the scope's transaction")
		}
		if _, err := o.Touch(ctx, "a", 1); err != nil { // plain methods of both packages
			return err
		}
		if _, err := other.Touch(ctx, "b", 2); err != nil {
			return err
		}
		err := o.PipelineTx(ctx, nil, func(p *a.Pipeline) error { // a pipeline of both, flushed in the scope
			n := b.WrapPipeline(p.Runtime()).CountGrp(1).AssertFound()
			p.SetGrp(n.Arg(), 3).AssertRows(1)
			return nil
		})
		if err != nil {
			return err
		}
		err = other.InTx(ctx, nil, func(c *b.Queries) error {
			inner++
			_, err := c.Touch(ctx, "c", 3)
			return err
		}, runtime.WithTxRetry(runtime.DefaultRetryPolicy()))
		if err != nil {
			return err
		}
		if attempts == 1 {
			return transient{}
		}
		return nil
	}, runtime.WithTxRetry(runtime.TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: 2}))
	if err != nil || attempts != 2 || inner != 2 {
		t.Fatalf("err = %v, attempts = %d, inner = %d; want 2 attempts of one scope, nothing retried inside", err, attempts, inner)
	}
	// The committed state is that of ONE run on the original data: the pipeline gave item 3 the number of items
	// in group 1 (2). Had the first attempt's write survived, the second would have counted 1 (item 3 had left
	// the group), so the group of item 3 tells a rolled-back attempt from a leaked one.
	if n1, n2, n3 := nameOf(t, db, 1), nameOf(t, db, 2), nameOf(t, db, 3); n1 != "a" || n2 != "y-bb" || n3 != "z-bc" {
		t.Errorf("names = %q %q %q: the retry did not re-execute the whole scope exactly once", n1, n2, n3)
	}
	if g := grpOf(t, db, 3); g != 2 {
		t.Errorf("grp(3) = %d, want the count 2 computed in the scope", g)
	}

	// A failure that is not retryable rolls every package's work back, and nothing is retried.
	errStop := errors.New("stop")
	attempts = 0
	err = qa.InTx(ctx, nil, func(o *a.Queries) error {
		attempts++
		other := qb.WithTx(o.Tx())
		defer other.Close()
		if _, err := other.Touch(ctx, "rolled-back", 1); err != nil {
			return err
		}
		if _, err := o.Touch(ctx, "rolled-back", 2); err != nil {
			return err
		}
		return errStop
	}, runtime.WithTxRetry(runtime.DefaultRetryPolicy()))
	if !errors.Is(err, errStop) || attempts != 1 {
		t.Fatalf("err = %v, attempts = %d", err, attempts)
	}
	if n1, n2 := nameOf(t, db, 1), nameOf(t, db, 2); n1 != "a" || n2 != "y-bb" {
		t.Errorf("a failed scope committed: %q %q", n1, n2)
	}
}

// A view of a nil transaction has no connection to run on: it fails where the mistake is, not on first use.
func TestWithTxOfNilTxPanics(t *testing.T) {
	t.Parallel()
	qa := a.New(openDB(t))
	defer func() {
		if r, _ := recover().(string); !strings.Contains(r, "nil *sql.Tx") {
			t.Errorf("recovered %q", r)
		}
	}()
	qa.WithTx(qa.Tx())
}

// Transaction options cannot change a transaction that is already running: InTx and PipelineTx on a joined view
// refuse them (they would be ignored), and nothing runs.
func TestJoinedViewsRefuseTxOptions(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa, qb := a.New(db), b.New(db)
	ctx := context.Background()
	ro := &sql.TxOptions{ReadOnly: true}
	err := qa.InTx(ctx, nil, func(o *a.Queries) error {
		cat := qb.WithTx(o.Tx())
		defer cat.Close()
		ran := false
		if err := cat.InTx(ctx, ro, func(c *b.Queries) error { ran = true; return nil }); !errors.Is(err, runtime.ErrInvalidArgument) || ran {
			t.Errorf("InTx with options on a joined view: err = %v, ran = %v", err, ran)
		}
		err := cat.PipelineTx(ctx, ro, func(p *b.Pipeline) error { ran = true; return nil })
		if !errors.Is(err, runtime.ErrInvalidArgument) || ran {
			t.Errorf("PipelineTx with options on a joined view: err = %v, ran = %v", err, ran)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
