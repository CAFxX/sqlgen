package rt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

// A one operation reports at most one row, whatever its statement matches, however the rows are read: on
// the sequential path, as a producer of a forwarded value, and from the rows a wire driver returns.
func TestOneOperationRowCountOfManyRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	desc := &QueryDescriptor{StmtVerb: VerbSelect, StaticSQL: "SELECT id FROM t", Segments: []string{"SELECT id FROM t"}, ResultCols: []string{"id"}}
	scan := func(r RowScanner, v *int64) error { return r.Scan(v) }
	cfg := &mockDriverConfig{rowsCols: []string{"id"}, rowsData: [][]driver.Value{{int64(4)}, {int64(5)}, {"not a number"}}}
	db := newMockDB(t, cfg)
	cache := NewStmtCache()
	t.Cleanup(func() { _ = cache.Close() })
	queue := func(p *Pipeline) *RowFuture[int64] {
		return QueueRow(p, 1, desc, RenderInput{}, MakeVariantKey(1, 0, 0, 0), nil, nil, nil, scan)
	}
	check := func(what string, f *RowFuture[int64], gt *IfChain[*Pipeline]) {
		t.Helper()
		if v, err := f.Get(); v != 4 || err != nil || f.op.RowCount != 1 || gt.Taken(0) {
			t.Fatalf("%s: value %d, %v, %d rows, RowsGt(1) taken %v", what, v, err, f.op.RowCount, gt.Taken(0))
		}
	}

	// only the first row is scanned, as database/sql's QueryRow does: the third one is never read
	for _, producer := range []bool{false, true} {
		p := NewPipeline(ctx, db, cache, nil, false, EnginePostgres)
		f := queue(p).AssertRows(1)
		gt := p.If(f.RowsGt(1), func(p *Pipeline) { queueTestExec(p) })
		if producer {
			f.Arg()
		}
		if err := p.Flush(); err != nil {
			t.Fatalf("producer=%v: %v", producer, err)
		}
		check("sequential", f, gt)
	}

	// a forwarded value needs the statement to match exactly one row
	p := NewPipeline(ctx, db, cache, nil, false, EnginePostgres)
	f := queue(p)
	fwdExec(p, fwdUpdate, "x", bound(p, f.Arg()), bound(p, f.Arg()))
	var arg *ArgError
	if err := p.Flush(); !errors.As(err, &arg) || arg.Got != 3 {
		t.Fatalf("forwarding from three rows: %v", err)
	}

	// the wire path's reader
	rows, err := db.QueryContext(ctx, "SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer func(r *sql.Rows) { _ = r.Close() }(rows)
	p = NewPipeline(ctx, db, cache, nil, false, EnginePostgres)
	f = queue(p)
	if n, err := f.op.ScanWireRows(rows); n != 1 || err != nil || f.val != 4 {
		t.Fatalf("wire rows: %d rows, value %d, %v", n, f.val, err)
	}

	for dialect, want := range map[Dialect]string{DialectDollar: "LEAST(COUNT(*),1) = 0", DialectQuestion: "MIN(COUNT(*),1) = 0"} {
		var b strings.Builder
		if _, err := streamOpSQL(&b, dialect, desc, &RenderInput{}, &OpDecorators{AssertRows: 0}, true, nil, 0, nil, nil, nil); err != nil || !strings.Contains(b.String(), want) {
			t.Fatalf("%v: %s", err, b.String())
		}
	}
}
