package runtime_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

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

// A pipeline written against the facade alone, on a generated package over SQLite: labelled and asserted
// futures, an If chain on column conditions, and values forwarded from a row and from an INSERT's key. (The
// conditions themselves are checked in cond_property_test.go.)
func TestFuturesConditionsAndChainsThroughTheFacade(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openItems(t)
	q := a.New(db, runtime.WithMaxPreparedStmts(8), runtime.WithMaxSQLVariants(8), runtime.WithMaxBatchParams(100))
	defer q.Close()

	var (
		row   *runtime.RowFuture[a.Item]
		list  *runtime.SliceFuture[a.Item]
		exec  *runtime.ExecFuture
		add   *runtime.ExecFuture
		chain *runtime.IfChain[*a.Pipeline]
	)
	err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		row = p.GetItem(1).Label("row").AssertRows(1).AssertFound()
		list = p.ListItems(a.PickQuery(1)).Label("list").AssertRows(2)
		p.ListItems(a.PickQuery(2)).AssertFound()
		exec = p.Touch("w", 2).Label("touch").AssertRows(1).AssertFound()
		where := a.GetItemWhere(row).IsID(1)
		sliceWhere := a.ListItemsWhere(list).IDAbove(0)
		chain = p.If(where.And(sliceWhere), func(p *a.Pipeline) { p.Touch("if", 1) }).
			ElseIf(exec.Found().Not(), func(p *a.Pipeline) { p.Touch("elseif", 3) }).
			Else(func(p *a.Pipeline) { p.Touch("else", 3) })
		// forwarded arguments: a value, the id an INSERT generated, a row's value
		p.SetGrp(runtime.Val(int64(7)), 2)
		add = p.AddItem(9, "new")
		p.SetGrp(add.LastInsertIDArg(), 1)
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
	if !chain.Taken(0) || chain.Taken(1) || chain.Taken(2) || chain.Skipped() {
		t.Fatalf("chain: Taken(0..2) = %v %v %v, Skipped = %v; want the If arm only", chain.Taken(0), chain.Taken(1), chain.Taken(2), chain.Skipped())
	}
	res, err := add.Result()
	if err != nil {
		t.Fatal(err)
	}
	newID, err := res.LastInsertId()
	if err != nil || newID != 4 {
		t.Fatalf("LastInsertId = %d, %v", newID, err)
	}
	for id, want := range map[int64]int64{1: newID, 2: 7, 3: 7} {
		var got int64
		if err := db.QueryRow("SELECT grp FROM items WHERE id = ?", id).Scan(&got); err != nil || got != want {
			t.Errorf("grp of item %d = %d, %v; want %d", id, got, err, want)
		}
	}
}

// The zero PipelineCond is invalid, and a nil iterator or callback is ErrNilArgument.
func TestZeroConditionAndNilArguments(t *testing.T) {
	t.Parallel()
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
	if (runtime.Query{}).IsValid() || !a.PickQuery(1).IsValid() {
		t.Fatal("Query.IsValid does not tell a bound query from the zero Query")
	}
	if _, err := runtime.AppendTo[int](nil, nil); !errors.Is(err, runtime.ErrNilArgument) {
		t.Fatalf("AppendTo(nil seq) = %v", err)
	}
}

// The Stream form of an exec statement whose parameters travel in a struct runs it in chunks, each with the
// struct's other fields and the chunk in place of the collection.
func TestExecStreamWithAParameterStruct(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openItems(t)
	q := a.New(db, runtime.WithMaxBatchParams(8))
	defer q.Close()
	var ids []int64
	for id := int64(1); id <= 40; id++ {
		ids = append(ids, id)
		if _, err := db.Exec("INSERT OR IGNORE INTO items VALUES (?, ?, 'n')", id, 1+id%2); err != nil {
			t.Fatal(err)
		}
	}
	var inGroup int64
	if err := db.QueryRow("SELECT count(*) FROM items WHERE grp = 1").Scan(&inGroup); err != nil {
		t.Fatal(err)
	}
	res, err := q.DropItemsStream(ctx, a.DropItemsParams{G: 1}, runtime.FromSlice(ids))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != inGroup {
		t.Fatalf("RowsAffected = %d, %v; want %d", n, err, inGroup)
	}
	var left, others int64
	if err := db.QueryRow("SELECT count(*), count(*) FILTER (WHERE grp <> 1) FROM items").Scan(&left, &others); err != nil {
		t.Fatal(err)
	}
	if left != int64(len(ids))-inGroup || others != left {
		t.Fatalf("%d rows left, %d of other groups; want %d, all of other groups", left, others, int64(len(ids))-inGroup)
	}
}

// conflict is a serialization failure as an application may hand it on: it carries the database's code.
type conflict struct{}

func (conflict) Error() string    { return "could not serialize access" }
func (conflict) SQLState() string { return "40001" }

// The retry option runs a transaction that fails with a transient conflict again, up to its limit; without it
// the first failure is final.
func TestRetryOptionsThroughTheFacade(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := a.New(openItems(t))
	defer q.Close()
	pol := runtime.DefaultRetryPolicy()
	if pol.MaxRetries <= 0 {
		t.Fatalf("DefaultRetryPolicy = %+v", pol)
	}
	pol.BaseDelay, pol.MaxDelay = time.Nanosecond, time.Nanosecond
	for _, tc := range []struct {
		name     string
		failures int
		opts     []runtime.TxOption
		attempts int
		fails    bool
	}{
		{"without the option", 1, nil, 1, true},
		{"until it succeeds", 2, []runtime.TxOption{runtime.WithTxRetry(pol)}, 3, false},
		{"up to the limit", pol.MaxRetries + 5, []runtime.TxOption{runtime.WithTxRetry(pol)}, pol.MaxRetries + 1, true},
	} {
		attempts := 0
		err := q.InTx(ctx, nil, func(*a.Queries) error {
			if attempts++; attempts <= tc.failures {
				return conflict{}
			}
			return nil
		}, tc.opts...)
		if attempts != tc.attempts || errors.Is(err, conflict{}) != tc.fails || !tc.fails && err != nil {
			t.Errorf("%s: %d attempts, err = %v; want %d attempts, failure %v", tc.name, attempts, err, tc.attempts, tc.fails)
		}
	}
}

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("fake") }

type fakeConnector struct{}

func (fakeConnector) Connect(context.Context) (driver.Conn, error) { return nil, errors.New("fake") }
func (fakeConnector) Driver() driver.Driver                        { return fakeDriver{} }

// Wrapping a connector twice is the same as wrapping it once.
func TestWrapConnectorIsIdempotent(t *testing.T) {
	t.Parallel()
	w := runtime.WrapConnector(fakeConnector{})
	if w == nil || runtime.WrapConnector(w) != w {
		t.Fatal("WrapConnector wrapped its own result again")
	}
}
