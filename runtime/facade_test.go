package runtime_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
	_ "modernc.org/sqlite"
)

func openItems(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, name TEXT NOT NULL);
		INSERT INTO items VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 1, 'z');`); err != nil {
		t.Fatal(err)
	}
	return db
}

// Every method an application may call on the futures, conditions and If chains of package runtime reaches
// the implementation in package rt and gives its answer, on a generated package over SQLite.
func TestFuturesConditionsAndChainsThroughTheFacade(t *testing.T) {
	ctx := context.Background()
	q := a.New(openItems(t), runtime.WithMaxPreparedStmts(8), runtime.WithMaxSQLVariants(8), runtime.WithMaxBatchParams(100))
	defer q.Close()

	var (
		row   *runtime.RowFuture[a.Item]
		list  *runtime.SliceFuture[a.Item]
		exec  *runtime.ExecFuture
		chain *runtime.IfChain[*a.Pipeline]
		conds []runtime.PipelineCond
		setG  *runtime.ExecFuture
	)
	err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		row = p.GetItem(1).Label("row").AssertRows(1).AssertFound()
		list = p.ListItems(a.PickQuery(1)).Label("list").AssertRows(2)
		p.ListItems(a.PickQuery(2)).AssertFound()
		exec = p.Touch("w", 2).Label("touch").AssertRows(1).AssertFound()
		for _, f := range []interface {
			RowsEq(int64) runtime.PipelineCond
			RowsGt(int64) runtime.PipelineCond
			RowsGe(int64) runtime.PipelineCond
			RowsLt(int64) runtime.PipelineCond
			RowsLe(int64) runtime.PipelineCond
			Found() runtime.PipelineCond
			NotFound() runtime.PipelineCond
		}{row, list, exec} {
			conds = append(conds, f.RowsEq(1), f.RowsGt(0), f.RowsGe(1), f.RowsLt(5), f.RowsLe(5), f.Found(), f.NotFound())
		}
		where := row.WhereCol("id = ?", 1)
		sliceWhere := list.WhereCol("id > ?", 0)
		conds = append(conds, where.Or(sliceWhere))
		chain = p.If(where.And(sliceWhere), func(p *a.Pipeline) { p.Touch("if", 1) }).
			ElseIf(exec.Found().Not(), func(p *a.Pipeline) { p.Touch("elseif", 3) }).
			Else(func(p *a.Pipeline) { p.Touch("else", 3) })
		// A forwarded argument: the row's id and the id of a write.
		setG = p.SetGrp(runtime.Val(int64(2)), 3)
		p.SetGrp(exec.LastInsertIDArg(), 1)
		p.SetGrp(p.GetGrp(2).Arg(), 3)
		_ = p.Runtime()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := row.Get(); err != nil || got.ID != 1 {
		t.Fatalf("RowFuture.Get = %+v, %v", got, err)
	}
	if got, err := list.Get(); err != nil || len(got) != 2 {
		t.Fatalf("SliceFuture.Get = %+v, %v", got, err)
	}
	if res, err := exec.Result(); err != nil || res == nil {
		t.Fatalf("ExecFuture.Result = %v, %v", res, err)
	}
	if n, err := exec.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("ExecFuture.RowsAffected = %d, %v", n, err)
	}
	if n, err := setG.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("SetGrp RowsAffected = %d, %v", n, err)
	}
	if !chain.Taken(0) || chain.Taken(1) || chain.Taken(2) || chain.Skipped() {
		t.Fatalf("chain: Taken(0..2) = %v %v %v, Skipped = %v; want the If arm only", chain.Taken(0), chain.Taken(1), chain.Taken(2), chain.Skipped())
	}
	_ = conds
}

// The zero PipelineCond is invalid, and a nil iterator or callback is ErrNilArgument.
func TestZeroConditionAndNilArguments(t *testing.T) {
	ctx := context.Background()
	q := a.New(openItems(t))
	defer q.Close()
	err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		p.If(runtime.PipelineCond{}, func(p *a.Pipeline) { p.Touch("never", 1) })
		return nil
	})
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Fatalf("zero PipelineCond: err = %v, want ErrInvalidArgument", err)
	}
	if err := q.InTx(ctx, nil, nil); !errors.Is(err, runtime.ErrNilArgument) {
		t.Fatalf("InTx(nil fn) = %v, want ErrNilArgument", err)
	}
	if !errors.Is(runtime.ErrNilArgument, runtime.ErrNilArgument) || (runtime.Query{}).IsValid() || !a.PickQuery(1).IsValid() {
		t.Fatal("Query.IsValid or the sentinels do not behave")
	}
	if _, err := runtime.AppendTo[int](nil, nil); !errors.Is(err, runtime.ErrNilArgument) {
		t.Fatalf("AppendTo(nil seq) = %v", err)
	}
}

// A transaction with the retry option, and the classification of its errors.
func TestRetryOptionsThroughTheFacade(t *testing.T) {
	ctx := context.Background()
	q := a.New(openItems(t))
	defer q.Close()
	pol := runtime.DefaultRetryPolicy()
	if pol.MaxRetries <= 0 {
		t.Fatalf("DefaultRetryPolicy = %+v", pol)
	}
	calls := 0
	if err := q.InTx(ctx, nil, func(*a.Queries) error { calls++; return nil }, runtime.WithTxRetry(pol)); err != nil || calls != 1 {
		t.Fatalf("InTx = %v after %d calls", err, calls)
	}
	if runtime.IsRetryableTxError(errors.New("boom"), false) || runtime.IsRetryableTxError(nil, true) {
		t.Fatal("a plain error is not retryable")
	}
}

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("fake") }

type fakeConnector struct{}

func (fakeConnector) Connect(context.Context) (driver.Conn, error) { return nil, errors.New("fake") }
func (fakeConnector) Driver() driver.Driver                        { return fakeDriver{} }

// Wrapping a connector twice is the same as wrapping it once.
func TestWrapConnectorIsIdempotent(t *testing.T) {
	w := runtime.WrapConnector(fakeConnector{})
	if w == nil || runtime.WrapConnector(w) != w {
		t.Fatal("WrapConnector wrapped its own result again")
	}
}
