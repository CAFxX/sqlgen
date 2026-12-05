package clearing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// openSQLite is a database of one connection, with the schema statements applied.
func openSQLite(t testing.TB, dsn string, schema ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	for _, ddl := range schema {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// Every way a generated call can fail on the database side reports the error and leaves nothing behind:
// a closed database fails before a statement (or the implicit transaction of a multi-chunk call) starts, a
// database without the schema fails the statement after the implicit transaction began, and that
// transaction is rolled back.
func TestDatabaseErrorsAreReportedByEveryCallShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	open := func(closed bool) *Queries {
		db := openSQLite(t, ":memory:")
		if closed {
			_ = db.Close()
		}
		q := New(db, runtime.WithMaxBatchParams(1)) // one row per statement: 3 rows are three chunks
		t.Cleanup(func() { _ = q.Close() })
		return q
	}
	settlements := []MarginSettlement{{FirmID: 2, AccountID: 2}, {FirmID: 1, AccountID: 1}, {FirmID: 1, AccountID: 2}}
	orders := []OrderSubmission{{FirmID: 2, AccountID: 1, ClientOrderID: "c"}, {FirmID: 1, AccountID: 1, ClientOrderID: "a"}, {FirmID: 1, AccountID: 2, ClientOrderID: "b"}}

	for _, tc := range []struct {
		name string
		q    *Queries
	}{{"closed database", open(true)}, {"no schema", open(false)}} {
		q := tc.q
		check := func(what string, err error) {
			t.Helper()
			if err == nil {
				t.Errorf("%s: %s succeeded, want an error", tc.name, what)
			}
		}
		// 1 row: a single statement; 3 rows: more than one chunk, so an implicit transaction.
		for _, n := range []int{1, 3} {
			_, err := q.ApplyMarginSettlements(ctx, settlements[:n])
			check("ApplyMarginSettlements", err)
			_, err = q.IngestOrders(ctx, orders[:n], 1)
			check("IngestOrders", err)
			_, err = q.CancelOrdersByIDs(ctx, 1, 1, []int64{3, 1, 2}[:n])
			check("CancelOrdersByIDs", err)
		}
		// drain is nil for a sequence that yields no error, one that yields nothing included.
		check("IngestOrdersSeq", drain(q.IngestOrdersSeq(ctx, orders, 1)))
		check("CancelOrdersByIDsSeq", drain(q.CancelOrdersByIDsSeq(ctx, 1, 1, []int64{3, 1, 2})))
		_, err := q.ListOpenOrdersForSymbol(ctx, "X", "buy", 5)
		check("ListOpenOrdersForSymbol", err)
		check("ListOpenOrdersForSymbolSeq", drain(q.ListOpenOrdersForSymbolSeq(ctx, "X", "buy", 5)))
		positions := FilteredPositionsSubqueryQuery(
			EligibleAccountsSubqueryQuery([]int64{1}, "active"), ActiveInstrumentsSubqueryQuery([]string{"future"}))
		cursor, order := QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}
		_, err = q.QueryRiskPositionsPage(ctx, positions, cursor, order, 0)
		check("QueryRiskPositionsPage", err)
		check("QueryRiskPositionsPageSeq", drain(q.QueryRiskPositionsPageSeq(ctx, positions, cursor, order, 10)))
		_, err = q.GetMarginAccount(ctx, 1, 1)
		check("GetMarginAccount", err)
		_, err = q.GetAccountCollateralCents(ctx, 1, 1)
		check("GetAccountCollateralCents", err)
		_, err = q.TotalExchangeEquityCents(ctx)
		check("TotalExchangeEquityCents", err)
		_, err = q.TotalNetPositionBySymbol(ctx, "X")
		check("TotalNetPositionBySymbol", err)
		_, err = q.CountClearingFills(ctx)
		check("CountClearingFills", err)
		_, err = q.CountComplianceNotices(ctx, "n")
		check("CountComplianceNotices", err)
	}
}

// A row that cannot be read into the statement's types is an error of every call shape that returns rows,
// also of a chunked one, whose implicit transaction is then rolled back.
func TestUnreadableRowsAreReportedByEveryCallShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openSQLite(t, ":memory:", SchemaDDL)
	q := New(db, runtime.WithMaxBatchParams(1)) // one row per statement
	t.Cleanup(func() { _ = q.Close() })
	poison := func() { // every table gets a row with text where a number belongs
		t.Helper()
		if _, err := db.Exec(`
			DELETE FROM orders; DELETE FROM margin_accounts; DELETE FROM positions; DELETE FROM instruments;
			INSERT INTO orders VALUES (1, 1, 'x', 'X', 'buy', 1, 1, 'open', 'a', 0);
			INSERT INTO margin_accounts VALUES (1, 1, 'active', 'x', 0, 0, 1, 0);
			INSERT INTO instruments VALUES ('X', 'future', 1, 0, 1);
			INSERT INTO positions VALUES (1, 1, 1, 'X', 'x', 0, 0, 0, 0, 0, 0)`); err != nil {
			t.Fatal(err)
		}
	}
	orders := []OrderSubmission{
		{FirmID: 1, AccountID: 1, ClientOrderID: "a"}, {FirmID: 1, AccountID: 1, ClientOrderID: "b"},
	}
	positions := FilteredPositionsSubqueryQuery(
		EligibleAccountsSubqueryQuery([]int64{1}, "active"), ActiveInstrumentsSubqueryQuery([]string{"future"}))
	page := func() (QueryRiskPositionsPageSeek, QueryRiskPositionsPageOrder) {
		return QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}
	}
	cursor, order := page()
	for name, call := range map[string]func() error{
		"IngestOrders, one chunk":  func() error { _, err := q.IngestOrders(ctx, orders[:1], 1); return err },
		"IngestOrders, two chunks": func() error { _, err := q.IngestOrders(ctx, orders, 1); return err },
		"IngestOrdersSeq":          func() error { return drain(q.IngestOrdersSeq(ctx, orders, 1)) },
		"CancelOrdersByIDs":        func() error { _, err := q.CancelOrdersByIDs(ctx, 1, 1, []int64{1}); return err },
		"CancelOrdersByIDs, two chunks": func() error {
			_, err := q.CancelOrdersByIDs(ctx, 1, 1, []int64{2, 1})
			return err
		},
		"CancelOrdersByIDsSeq": func() error { return drain(q.CancelOrdersByIDsSeq(ctx, 1, 1, []int64{1})) },
		"CancelOrdersByIDsStreamSeq": func() error {
			return drain(q.CancelOrdersByIDsStreamSeq(ctx, 1, 1, runtime.FromSlice([]int64{1})))
		},
		"ListOpenOrdersForSymbol": func() error { _, err := q.ListOpenOrdersForSymbol(ctx, "X", "buy", 5); return err },
		"ListOpenOrdersForSymbolSeq": func() error {
			return drain(q.ListOpenOrdersForSymbolSeq(ctx, "X", "buy", 5))
		},
		"GetMarginAccount": func() error { _, err := q.GetMarginAccount(ctx, 1, 1); return err },
		"GetAccountCollateralCents": func() error {
			_, err := q.GetAccountCollateralCents(ctx, 1, 1)
			return err
		},
		"QueryRiskPositionsPage": func() error {
			_, err := q.QueryRiskPositionsPage(ctx, positions, cursor, order, 5)
			return err
		},
		"QueryRiskPositionsPageSeq": func() error {
			return drain(q.QueryRiskPositionsPageSeq(ctx, positions, cursor, order, 5))
		},
		"pipeline": func() error {
			p := q.Pipeline(ctx)
			p.ListOpenOrdersForSymbol("X", "buy", 5)
			return p.Flush()
		},
	} {
		poison()
		if err := call(); err == nil || !strings.Contains(err.Error(), `"x"`) {
			t.Errorf("%s: err = %v, want the conversion error", name, err)
		}
	}
}

// drain returns the error that ends seq, or nil.
func drain[T any](seq iter.Seq2[T, error]) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// The implicit transaction of a chunked call whose COMMIT fails reports it, and nothing was written.
func TestFailedImplicitCommitIsReported(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// Triggers leave a dangling reference behind, which a deferred foreign key reports at COMMIT only.
	db := openSQLite(t, "file::memory:?_pragma=foreign_keys(1)", SchemaDDL, `
		CREATE TABLE parent (id INTEGER PRIMARY KEY);
		CREATE TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
		INSERT INTO orders VALUES (1, 1, 1, 'X', 'buy', 1, 1, 'open', 'a', 0), (2, 1, 1, 'X', 'buy', 1, 1, 'open', 'b', 0);
		CREATE TRIGGER ta AFTER INSERT ON margin_accounts BEGIN INSERT INTO child VALUES (1); END;
		CREATE TRIGGER to1 AFTER INSERT ON orders BEGIN INSERT INTO child VALUES (1); END;
		CREATE TRIGGER to2 AFTER UPDATE ON orders BEGIN INSERT INTO child VALUES (1); END`)
	q := New(db, runtime.WithMaxBatchParams(1))
	t.Cleanup(func() { _ = q.Close() })
	_, settle := q.ApplyMarginSettlements(ctx, []MarginSettlement{{FirmID: 1, AccountID: 1}, {FirmID: 1, AccountID: 2}})
	_, ingest := q.IngestOrders(ctx, []OrderSubmission{{ClientOrderID: "c"}, {ClientOrderID: "d"}}, 1)
	_, cancel := q.CancelOrdersByIDs(ctx, 1, 1, []int64{1, 2})
	for name, err := range map[string]error{"ApplyMarginSettlements": settle, "IngestOrders": ingest, "CancelOrdersByIDs": cancel} {
		if err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
			t.Errorf("%s: err = %v, want the failed COMMIT", name, err)
		}
	}
	var written int
	if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM margin_accounts) + (SELECT COUNT(*) FROM orders
		WHERE status <> 'open' OR order_id > 2)`).Scan(&written); err != nil || written != 0 {
		t.Errorf("rows written by failed calls: %d, %v", written, err)
	}
}

// An option passed twice, or a nil option, is an error: on the statement itself, and on a subquery
// composed into it.
func TestRepeatedAndNilOptionsAreErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := New(openSQLite(t, ":memory:", SchemaDDL))
	t.Cleanup(func() { _ = q.Close() })
	eligible := EligibleAccountsSubqueryQuery([]int64{1}, "active")
	active := ActiveInstrumentsSubqueryQuery([]string{"future"})
	positions := FilteredPositionsSubqueryQuery(eligible, active)
	cases := map[string]struct {
		sub  runtime.Query
		opts []QueryRiskPositionsPageOption
	}{
		"nil option": {positions, []QueryRiskPositionsPageOption{nil}},
	}
	for _, o := range []QueryRiskPositionsPageOption{WithGreeks(), WithFirmInfo(), ForAccounts([]int64{1}), WithMinNotional(1)} {
		cases[fmt.Sprintf("%T twice", o)] = struct {
			sub  runtime.Query
			opts []QueryRiskPositionsPageOption
		}{positions, []QueryRiskPositionsPageOption{o, o}}
	}
	for name, bad := range map[string]runtime.Query{
		"eligible, RequireKYC twice": EligibleAccountsSubqueryQuery([]int64{1}, "active", RequireKYC(), RequireKYC()),
		"eligible, margin twice":     EligibleAccountsSubqueryQuery([]int64{1}, "active", WithMinMarginRatio(1), WithMinMarginRatio(2)),
		"eligible, nil":              EligibleAccountsSubqueryQuery([]int64{1}, "active", nil),
		"instruments, flag twice":    ActiveInstrumentsSubqueryQuery([]string{"future"}, OnlyMarginable(), OnlyMarginable()),
		"instruments, haircut twice": ActiveInstrumentsSubqueryQuery([]string{"future"}, WithMaxHaircut(1), WithMaxHaircut(2)),
		"instruments, nil":           ActiveInstrumentsSubqueryQuery([]string{"future"}, nil),
		"positions, quantity twice":  FilteredPositionsSubqueryQuery(eligible, active, WithMinAbsQuantity(1), WithMinAbsQuantity(2)),
		"positions, nil":             FilteredPositionsSubqueryQuery(eligible, active, nil),
	} {
		sub := bad
		switch {
		case strings.HasPrefix(name, "eligible"):
			sub = FilteredPositionsSubqueryQuery(bad, active)
		case strings.HasPrefix(name, "instruments"):
			sub = FilteredPositionsSubqueryQuery(eligible, bad)
		}
		cases[name] = struct {
			sub  runtime.Query
			opts []QueryRiskPositionsPageOption
		}{sub, nil}
	}
	for name, c := range cases {
		_, err := q.QueryRiskPositionsPage(ctx, c.sub, QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}, 5, c.opts...)
		if !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrInvalidArgument", name, err)
		}
	}
}

// A collection too large for one statement cannot be queued on a pipeline, which does not chunk.
func TestQueuedCollectionTooLarge(t *testing.T) {
	t.Parallel()
	q := New(openSQLite(t, ":memory:", SchemaDDL))
	t.Cleanup(func() { _ = q.Close() })
	const n = 40_000 // beyond SQLite's parameters of one statement
	for name, queue := range map[string]func(*Pipeline){
		"ApplyMarginSettlements": func(p *Pipeline) { p.ApplyMarginSettlements(make([]MarginSettlement, n)) },
		"IngestOrders":           func(p *Pipeline) { p.IngestOrders(make([]OrderSubmission, n), 1) },
		"CancelOrdersByIDs":      func(p *Pipeline) { p.CancelOrdersByIDs(1, 1, make([]int64, n)) },
	} {
		p := q.Pipeline(context.Background())
		queue(p)
		var tooLarge *runtime.CollectionTooLargeError
		if err := p.Flush(); !errors.As(err, &tooLarge) || !strings.Contains(tooLarge.Statement, name) {
			t.Errorf("%s: err = %v, want a *runtime.CollectionTooLargeError", name, err)
		}
	}
}

// A stream is not one transaction (DOCS.md, section 3.2): it ends with the error of its source, as it is,
// or where its consumer stops, and the chunks it had flushed by then stay committed.
func TestStreamKeepsTheChunksFlushedBeforeItStops(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	boom := errors.New("boom")
	for _, tc := range []struct {
		name      string
		stopAfter int // acknowledgements the consumer reads; 0 is all
		want      error
		cancelled int
	}{{"source error", 0, boom, 2}, {"consumer stops", 1, nil, 1}} {
		db := openSQLite(t, ":memory:", SchemaDDL, `INSERT INTO orders VALUES
			(1, 1, 1, 'X', 'buy', 1, 1, 'open', 'a', 0), (2, 1, 1, 'X', 'buy', 1, 1, 'open', 'b', 0),
			(3, 1, 1, 'X', 'buy', 1, 1, 'open', 'c', 0)`)
		q := New(db, runtime.WithMaxBatchParams(3)) // two scalars and one id: a chunk per id
		t.Cleanup(func() { _ = q.Close() })
		ids := func(yield func(int64, error) bool) {
			_ = yield(1, nil) && yield(2, nil) && yield(0, boom) && yield(3, nil)
		}
		read := 0
		var got error
		for _, err := range q.CancelOrdersByIDsStreamSeq(ctx, 9, 1, ids) {
			if got = err; err != nil {
				break
			}
			if read++; read == tc.stopAfter {
				break
			}
		}
		if got != tc.want {
			t.Errorf("%s: err = %v, want %v", tc.name, got, tc.want)
		}
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM orders WHERE status <> 'open'`).Scan(&n); err != nil || n != tc.cancelled {
			t.Errorf("%s: %d orders changed, want %d (%v)", tc.name, n, tc.cancelled, err)
		}
	}
}

// A nil iterator or callback is reported as runtime.ErrNilArgument before the database is touched.
func TestNilIteratorAndCallbackArgumentsAreErrors(t *testing.T) {
	t.Parallel()
	q := New(nil)
	ctx := context.Background()
	_, stream := q.ApplyMarginSettlementsStream(ctx, nil)
	var seqErr error
	for _, err := range q.IngestOrdersStreamSeq(ctx, nil, 0) {
		seqErr = err
	}
	_, manyStream := q.IngestOrdersStream(ctx, nil, 0)
	var sliceSeqErr error
	for _, err := range q.CancelOrdersByIDsStreamSeq(ctx, 1, 1, nil) {
		sliceSeqErr = err
	}
	for name, err := range map[string]error{
		"1D StreamSeq":   sliceSeqErr,
		"many StreamSeq": seqErr,
		"many Stream":    manyStream,
		"Stream":         stream,
		"InTx":           q.InTx(ctx, nil, nil),
		"PipelineTx":     q.PipelineTx(ctx, nil, nil),
	} {
		if !errors.Is(err, runtime.ErrNilArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrNilArgument", name, err)
		}
	}
}
