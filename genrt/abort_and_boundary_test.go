package genrt

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// A pipeline that could abort, and did not, is retried like any other: only the application's own abort error
// is not the database's.
func TestTransientFailureOfAPipelineThatCouldAbortIsRetried(t *testing.T) {
	t.Parallel()
	// a lost connection carries no database code: only that the pipeline's own statement returned it
	// says it may be retried
	lost := fmt.Errorf("read: %w", io.ErrUnexpectedEOF)
	db := newMockDB(t, &mockDriverConfig{failExec: lost})
	cache := NewStmtCache()
	t.Cleanup(func() { _ = cache.Close() })
	const retries = 2
	attempts := 0
	err := RunPipelineTx(context.Background(), db, cache, nil, false, EnginePostgres, nil,
		[]TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: retries, BaseDelay: time.Nanosecond, MaxDelay: time.Nanosecond})},
		func(p *Pipeline) error {
			attempts++
			f := p.QueueExec(modelExec.StmtID, modelExec, RenderInput{}, MakeVariantKey(modelExec.StmtID, 0, 0, 0), nil, &[]any{int64(1)}, nil)
			p.If(f.NotFound(), func(p *Pipeline) { p.Abort(errors.New("nothing there")) })
			return nil
		})
	if !errors.Is(err, lost) || attempts != retries+1 {
		t.Fatalf("%d attempts, err = %v; want %d attempts ending in the lost connection", attempts, err, retries+1)
	}
}

// A data or type error of a batch doubts the cached parameter descriptions it cast with, unless it is the
// error the application aborted the batch with, whatever code that carries.
func TestAbortErrorsLeaveParameterDescriptionsAlone(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"22P02", "42883", "40001"} {
		for _, abort := range []string{"none", "another", "the failure"} {
			c := NewStmtCache()
			const plain = "SELECT $1"
			c.storeParamTypes(c.paramTypesEpoch(), plain, []string{"int8"})
			shape := c.lookupParamTypes(plain)
			if shape == nil {
				t.Fatal("nothing cached")
			}
			failure := &mockError{msg: "failed", sqlState: state}
			ops := []PipelineOp{{described: shape, Err: failure}}
			if abort != "none" {
				own := error(failure)
				if abort == "another" {
					own = errors.New("another")
				}
				ops = append(ops, PipelineOp{Decorators: OpDecorators{IsAbort: true}, AbortErr: own})
			}
			doubted := c.doubtParamTypes(ops, failure)
			want := state != "40001" && abort != "the failure"
			if (doubted == shape) != want || (c.lookupParamTypes(plain) == nil) != want {
				t.Errorf("%s, aborting with %s: doubted %v, still cached %v", state, abort, doubted != nil, c.lookupParamTypes(plain) != nil)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// A doubted description that cannot be looked up again, for want of a connection, is no ground to retry.
func TestDescribingAgainWithoutAConnection(t *testing.T) {
	t.Parallel()
	db := newMockDB(t, &mockDriverConfig{})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	err := &doubtError{error: errors.New("failed"), db: db, cache: c, doubted: &paramShape{plain: "SELECT $1"}}
	if describedAnew(context.Background(), err) {
		t.Fatal("described anew over a closed database")
	}
}

// A batch in which a forwarded value's producer does not come before its consumer cannot be one round trip.
func TestForwardMySQLProducerMustComeFirst(t *testing.T) {
	t.Parallel()
	p := fwdPipeline(EngineSQLite)
	producer := fwdRow(p, fwdGetOrder, "alice")
	fwdExec(p, fwdInsertLine, bound(p, producer.Arg()), "s", int64(1))
	ops := fwdOps(p)
	fl := &MySQLFlavor{Returning: true, Forwarding: true}
	if _, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl}); err != nil {
		t.Fatal(err)
	}
	reversed := slices.Clone(ops)
	slices.Reverse(reversed)
	for name, batch := range map[string][]PipelineOp{"the producer is not in the batch": ops[1:], "the producer comes after": reversed} {
		_, err := RenderMySQLBatch(batch, MySQLRenderOptions{Flavor: fl})
		if !errors.Is(err, ErrWireNotApplicable) || !strings.Contains(err.Error(), "not an earlier operation") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

// A statement cannot have more sort columns than an Order can list: such a descriptor is refused as the
// program starts, not sorted by some of its columns.
func TestDescriptorWithTooManySortColumns(t *testing.T) {
	t.Parallel()
	register := func(n int) (refused any) {
		defer func() { refused = recover() }()
		RegisterDescriptor(EnginePostgres, &QueryDescriptor{Name: "Sorted", OrderCols: make([]string, n)})
		return nil
	}
	if r := register(MaxOrderCols); r != nil {
		t.Fatalf("%d sort columns: %v", MaxOrderCols, r)
	}
	if r, _ := register(MaxOrderCols + 1).(string); !strings.Contains(r, "Sorted") || !strings.Contains(r, "sort columns") {
		t.Fatalf("%d sort columns: %q", MaxOrderCols+1, r)
	}
	// a caller that names the columns itself gets an error, and no argument
	for _, n := range []int{MaxOrderCols, MaxOrderCols + 1} {
		var args []any
		err := AppendSeekArgs(&args, DialectDollar, "p.Sorted", "After", "Sort", make([]string, n), 0, NewSeek(0, make([]any, n)))
		if n <= MaxOrderCols && (err != nil || len(args) != n) || n > MaxOrderCols && (!errors.Is(err, ErrInvalidArgument) || len(args) != 0) {
			t.Fatalf("a cursor over %d sort columns: %d arguments, %v", n, len(args), err)
		}
	}
}

// A batch's failed assertion carries the row count its marker names, whatever its digits.
func TestPropertyAssertionMarkerCount(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(103, 107))
	counts := []int64{0, 9, 10, 90, 1099511627776, math.MaxInt64}
	for range 500 {
		counts = append(counts, rng.Int64N(1<<rng.IntN(40)+1))
	}
	for _, n := range counts {
		op := &PipelineOp{Desc: modelExec, Decorators: OpDecorators{AssertRows: 1}}
		err := TranslateWireError(op, sqlStateErr{"22P02", fmt.Sprintf(`invalid input syntax for type integer: "%s%d"`, wireAssertMarker, n)})
		var failed *AssertionError
		if !errors.As(err, &failed) || !failed.GotKnown || failed.Got != n {
			t.Fatalf("a marker naming %d rows: %v", n, err)
		}
	}
}
