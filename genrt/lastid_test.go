package genrt

import (
	"errors"
	"strings"
	"testing"
)

// LastInsertId of an ExecFuture: the MySQL-family batch reads the generated key of every INSERT back in
// its summary row; the $N dialects have none, on every path.

var lastIDReads = &QueryDescriptor{Name: "ChildInsert", StmtID: 107, StmtVerb: VerbInsert,
	Segments: []string{"INSERT INTO orders (parent) VALUES (last_insert_id())"}}

func TestMySQLBatchReportsTheGeneratedKey(t *testing.T) {
	t.Parallel()
	fl := &MySQLFlavor{Returning: true, Forwarding: true}
	p := fwdPipeline(EngineSQLite)
	ins := fwdPlain(p, fwdInsertPlain, "a")
	upd := fwdPlain(p, fwdUpdate, 1, 2, 3)
	ops := fwdOps(p)
	b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"SET @sqlgen_p=0;" + mysqlLastIDReset +
			"INSERT INTO orders (customer) VALUES ('a');SET @sqlgen_n0=ROW_COUNT();" +
			"SET @sqlgen_l0=IF(LAST_INSERT_ID()=9223372036854775807,0,LAST_INSERT_ID());" + mysqlRestoreID,
		"SET @sqlgen_p=1;UPDATE orders SET a = 1, b = 2 WHERE id = 3;SET @sqlgen_n1=ROW_COUNT();",
		"SELECT @sqlgen_n0,@sqlgen_l0,@sqlgen_n1;",
	} {
		if !strings.Contains(b.SQL, want) {
			t.Fatalf("batch lacks\n%s\nin\n%s", want, b.SQL)
		}
	}
	// a failed batch may have stopped between a reset and its restore: the recovery restores
	if q := b.RecoverySQL(-1); !strings.HasSuffix(q, mysqlRestoreID) {
		t.Fatalf("recovery %q does not restore LAST_INSERT_ID()", q)
	}
	if u, err := RenderMySQLBatch(ops[1:], MySQLRenderOptions{Flavor: fl}); err != nil ||
		strings.Contains(u.SQL+u.RecoverySQL(-1), "LAST_INSERT_ID") {
		t.Fatalf("a batch without INSERTs touches LAST_INSERT_ID(): %v", err)
	}
	if _, err := b.Apply(ops, []any{int64(1), int64(42), int64(5)}); err != nil {
		t.Fatal(err)
	}
	for i := range ops { // what the pipeline does with the operations a wire driver filled in
		*p.opPtrs[i] = ops[i]
	}
	p.flushed = true
	for f, want := range map[*ExecFuture]int64{ins: 42, upd: 0} {
		res, err := f.Result()
		if err != nil {
			t.Fatal(err)
		}
		if id, err := res.LastInsertId(); id != want || err != nil {
			t.Fatalf("LastInsertId = %d, %v; want %d", id, err, want)
		}
	}
}

// mysqlLastIDReset is what comes before an INSERT outside If arms: the session's LAST_INSERT_ID() is saved, then
// reset unless it is 0 (mysqlRestoreID gives it back behind the statement).
const mysqlLastIDReset = "SET @sqlgen_lid=LAST_INSERT_ID();" +
	"DO LAST_INSERT_ID(IF(@sqlgen_lid<>0,9223372036854775807,@sqlgen_lid));"

// An INSERT inside an If arm resets the key only when its gates are open; one that reads LAST_INSERT_ID()
// itself cannot share a batch with the reset (it would see 0), so the batch is not applicable.
func TestMySQLBatchKeyResetIsGated(t *testing.T) {
	t.Parallel()
	fl := &MySQLFlavor{Returning: true, Forwarding: true}
	p := fwdPipeline(EngineSQLite)
	o := fwdRow(p, fwdGetOrder, "x")
	p.If(o.Found(), func(p *Pipeline) { fwdPlain(p, fwdInsertPlain, "a") })
	b, err := RenderMySQLBatch(fwdOps(p), MySQLRenderOptions{Flavor: fl})
	if err != nil {
		t.Fatal(err)
	}
	const want = "SET @sqlgen_lid=LAST_INSERT_ID();" +
		"DO LAST_INSERT_ID(IF((@sqlgen_c1=1) AND @sqlgen_lid<>0,9223372036854775807,@sqlgen_lid));"
	if !strings.Contains(b.SQL, want) {
		t.Fatalf("batch lacks %s in\n%s", want, b.SQL)
	}

	p = fwdPipeline(EngineSQLite)
	fwdPlain(p, lastIDReads)
	if _, err := RenderMySQLBatch(fwdOps(p), MySQLRenderOptions{Flavor: fl}); !errors.Is(err, ErrWireNotApplicable) || !strings.Contains(err.Error(), "LAST_INSERT_ID") {
		t.Fatalf("a statement reading LAST_INSERT_ID(): %v", err)
	}
	if !lastIDReads.readsLastInsertID() || fwdInsertPlain.readsLastInsertID() {
		t.Fatal("readsLastInsertID")
	}
}

// The $N dialects have no key: the sequential path reports ErrLastInsertIDNotAvailable too, whatever the
// driver says.
func TestDollarDialectLastInsertIDIsUnavailableOnEveryPath(t *testing.T) {
	t.Parallel()
	op := &PipelineOp{lastID: 5, lastIDKnown: true}
	if _, err := op.wireLastInsertID(DialectDollar); !errors.Is(err, ErrLastInsertIDNotAvailable) {
		t.Fatalf("wire: %v", err)
	}
	if id, err := op.wireLastInsertID(DialectQuestion); id != 5 || err != nil {
		t.Fatalf("question: %d, %v", id, err)
	}
	if _, err := (noLastInsertID{}).LastInsertId(); !errors.Is(err, ErrLastInsertIDNotAvailable) {
		t.Fatalf("sequential: %v", err)
	}
}

// Eight INSERTs in one batch (each one also reads its generated key back).
func BenchmarkRenderMySQLInserts(b *testing.B) {
	fl := &MySQLFlavor{}
	ops := make([]PipelineOp, 8)
	for i := range ops {
		ops[i] = PipelineOp{opIdx: i, Desc: fwdInsertPlain, stmtID: fwdInsertPlain.StmtID, Args: []any{"carol"}, Decorators: OpDecorators{AssertRows: -1}}
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl}); err != nil {
			b.Fatal(err)
		}
	}
}
