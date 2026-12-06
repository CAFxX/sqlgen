package rt

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// sharePG is a driver that answers the sequential describe (PREPARE, pg_prepared_statements, DEALLOCATE)
// with the types typeOf gives each $N of the prepared statement, and records every other statement with
// its argument count (a query returns one row: that count).
type sharePG struct {
	mu         sync.Mutex
	typeOf     func(sql string, n int) string
	prepareErr error
	version    string // what SELECT version() returns, or versionErr
	versionErr error
	versions   atomic.Int32
	prepared   map[string]string
	sent       []sentStmt
	describes  atomic.Int32
	deallocs   atomic.Int32
}

type sentStmt struct {
	sql  string
	args int
}

func (d *sharePG) Connect(context.Context) (driver.Conn, error) { return &sharePGConn{d: d}, nil }
func (d *sharePG) Driver() driver.Driver                        { return nil }

func (d *sharePG) last(t *testing.T) sentStmt {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.sent) == 0 {
		t.Fatal("nothing was sent")
	}
	return d.sent[len(d.sent)-1]
}

type sharePGConn struct{ d *sharePG }

func (c *sharePGConn) Prepare(q string) (driver.Stmt, error) {
	return nil, errors.New("sharePG: no prepared statements")
}
func (c *sharePGConn) Close() error              { return nil }
func (c *sharePGConn) Begin() (driver.Tx, error) { return c, nil }
func (c *sharePGConn) Commit() error             { return nil }
func (c *sharePGConn) Rollback() error           { return nil }

func (c *sharePGConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	d := c.d
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case strings.HasPrefix(q, "PREPARE "):
		d.describes.Add(1)
		if d.prepareErr != nil {
			return nil, d.prepareErr
		}
		name, body, _ := strings.Cut(strings.TrimPrefix(q, "PREPARE "), " AS ")
		if d.prepared == nil {
			d.prepared = map[string]string{}
		}
		d.prepared[name] = body
	case strings.HasPrefix(q, "DEALLOCATE "):
		d.deallocs.Add(1)
		delete(d.prepared, strings.TrimPrefix(q, "DEALLOCATE "))
	default:
		d.sent = append(d.sent, sentStmt{q, len(args)})
	}
	return driver.RowsAffected(1), nil
}

func (c *sharePGConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	d := c.d
	d.mu.Lock()
	defer d.mu.Unlock()
	if q == "SELECT version()" {
		d.versions.Add(1)
		if d.versionErr != nil {
			return nil, d.versionErr
		}
		return &shareRows{col: "version", vals: []driver.Value{cmp.Or(d.version, "PostgreSQL 18.1")}}, nil
	}
	if strings.Contains(q, "pg_prepared_statements") {
		body := d.prepared[args[0].Value.(string)]
		var types []driver.Value
		for _, n := range placeholderNums(body) {
			types = append(types, d.typeOf(body, n))
		}
		return &shareRows{col: "t", vals: types}, nil
	}
	d.sent = append(d.sent, sentStmt{q, len(args)})
	return &shareRows{col: "n", vals: []driver.Value{int64(len(args))}}, nil
}

// placeholderNums returns 1..the highest $N of q.
func placeholderNums(q string) []int {
	hi := 0
	for _, m := range dollarRe.FindAllStringSubmatch(q, -1) {
		n := 0
		for _, ch := range m[1] {
			n = n*10 + int(ch-'0')
		}
		hi = max(hi, n)
	}
	out := make([]int, hi)
	for k := range out {
		out[k] = k + 1
	}
	return out
}

type shareRows struct {
	col  string
	vals []driver.Value
}

func (r *shareRows) Columns() []string { return []string{r.col} }
func (r *shareRows) Close() error      { return nil }
func (r *shareRows) Next(dest []driver.Value) error {
	if len(r.vals) == 0 {
		return io.EOF
	}
	dest[0], r.vals = r.vals[0], r.vals[1:]
	return nil
}

// shareFixture: SELECT ... WHERE a = :x AND b = :x AND c = :y, :x repeated (Param 1).
func shareFixture(t *testing.T, verb StmtVerb) (*sharePG, *sql.DB, *QueryDescriptor) {
	t.Helper()
	d := &sharePG{typeOf: func(string, int) string { return "bigint" }}
	db := sql.OpenDB(d)
	t.Cleanup(func() { _ = db.Close() })
	desc := RegisterDescriptor(EnginePostgres, &QueryDescriptor{
		Name: "Shared", StmtVerb: verb, SharedParams: 1,
		Segments: []string{"SELECT n FROM t WHERE a = ", " AND b = ", " AND c = ", ""},
		Slots:    []Slot{{Kind: SlotScalar, Param: 1}, {Kind: SlotScalar, Param: 1}, {Kind: SlotScalar}},
	})
	return d, db, desc
}

func shareKeyOf(desc *QueryDescriptor) VariantKey { return MakeVariantKey(desc.StmtID, 0, 0, 0) }

// runShared runs the fixture's statement through each sequential entry point and returns what was sent.
func runShared(t *testing.T, c *StmtCache, db *sql.DB, tc *TxStmtCache, desc *QueryDescriptor, key VariantKey, d *sharePG) []sentStmt {
	t.Helper()
	ctx := context.Background()
	var out []sentStmt
	rows, ms, err := c.Query(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 7, 7, 8)
	if err != nil {
		t.Fatal(err)
	}
	ReleaseRows(tc, EnginePostgres, &rows, &ms)
	out = append(out, d.last(t))
	row, ms, err := c.QueryRow(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 7, 7, 8)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := row.Scan(&n); err != nil {
		t.Fatal(err)
	}
	_ = ms.Release()
	out = append(out, d.last(t))
	if _, err := c.Exec(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 7, 7, 8); err != nil {
		t.Fatal(err)
	}
	return append(out, d.last(t))
}

// The sequential path describes a shape once and shares the $N of a repeated parameter when the server
// typed its mentions alike, and keeps one per mention otherwise; every entry point sends what it renders.
func TestShareSequentialGate(t *testing.T) {
	t.Parallel()
	const sharedSQL = "SELECT n FROM t WHERE a = $1 AND b = $1 AND c = $2"
	const plainSQL = "SELECT n FROM t WHERE a = $1 AND b = $2 AND c = $3"
	for _, tc := range []struct {
		name  string
		types func(string, int) string
		want  sentStmt
	}{
		{"alike", func(string, int) string { return "bigint" }, sentStmt{sharedSQL, 2}},
		{"real and double", func(_ string, n int) string { return []string{"", "real", "double precision", "bigint"}[n] }, sentStmt{plainSQL, 3}},
		{"unnamed", func(_ string, n int) string { return []string{"", "", "", "bigint"}[n] }, sentStmt{plainSQL, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, db, desc := shareFixture(t, VerbSelect)
			d.typeOf = tc.types
			c := NewStmtCache()
			for _, got := range append(runShared(t, c, db, nil, desc, shareKeyOf(desc), d), runShared(t, c, db, nil, desc, shareKeyOf(desc), d)...) {
				if got != tc.want {
					t.Fatalf("sent %+v, want %+v", got, tc.want)
				}
			}
			if n := c.Stats().ShareDescribes; n != 1 || d.describes.Load() != 1 || d.deallocs.Load() != 1 {
				t.Fatalf("described %d times (driver %d, deallocated %d), want once", n, d.describes.Load(), d.deallocs.Load())
			}
		})
	}
}

// A key that is not exact is decided by its plain SQL; a transaction describes inside itself.
func TestShareSequentialInexactKeyAndTx(t *testing.T) {
	t.Parallel()
	d, db, desc := shareFixture(t, VerbSelect)
	c := NewStmtCache()
	inexact := MakeVariantKey(0, 0, 0, 0)
	if inexact.IsExact() {
		t.Fatal("the key is exact")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	tc := NewTxStmtCache(tx)
	for _, got := range runShared(t, c, db, tc, desc, inexact, d) {
		if got.args != 2 {
			t.Fatalf("sent %+v, want 2 arguments", got)
		}
	}
	if d.describes.Load() != 1 {
		t.Fatalf("described %d times", d.describes.Load())
	}
}

// A describe the server rejects: inside a transaction the statement fails with that error; outside, the shape
// runs unshared, for good when the rejection is definitive, and is described again otherwise.
func TestShareSequentialDescribeFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("in a transaction", func(t *testing.T) {
		t.Parallel()
		d, db, desc := shareFixture(t, VerbSelect)
		d.prepareErr = sqlStateErr{"42703", "server error 42703"}
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		tc := NewTxStmtCache(tx)
		c := NewStmtCache()
		key := shareKeyOf(desc)
		if _, _, err := c.Query(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 1, 1, 2); !errors.Is(err, d.prepareErr) {
			t.Fatalf("Query: %v, want the describe's error", err)
		}
		if _, _, err := c.QueryRow(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 1, 1, 2); !errors.Is(err, d.prepareErr) {
			t.Fatalf("QueryRow: %v", err)
		}
		if _, err := c.Exec(ctx, db, tc, false, key, desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 1, 1, 2); !errors.Is(err, d.prepareErr) {
			t.Fatalf("Exec: %v", err)
		}
	})
	for _, tc := range []struct {
		name      string
		err       error
		describes int32
	}{
		{"definitive", sqlStateErr{"42P18", "server error 42P18"}, 1},
		{"unsupported", sqlStateErr{"0A000", "server error 0A000"}, 1},
		{"transient", sqlStateErr{"08006", "server error 08006"}, 2},
		{"no state", errors.New("broken"), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, db, desc := shareFixture(t, VerbSelect)
			d.prepareErr = tc.err
			c := NewStmtCache()
			for range 2 {
				if _, err := c.Exec(ctx, db, nil, false, shareKeyOf(desc), desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 1, 1, 2); err != nil {
					t.Fatal(err)
				}
				if got := d.last(t); got.args != 3 {
					t.Fatalf("sent %+v, want it unshared", got)
				}
			}
			if d.describes.Load() != tc.describes {
				t.Fatalf("described %d times, want %d", d.describes.Load(), tc.describes)
			}
		})
	}
}

// Nothing is described for a statement that has no repeated parameter in its shape, that cannot be
// PREPAREd or runs on CockroachDB, or that runs without a cache or a connection, on the ? dialect: those run unshared.
func TestShareSequentialNotDescribed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("verb", func(t *testing.T) {
		t.Parallel()
		d, db, desc := shareFixture(t, VerbOther)
		c := NewStmtCache()
		runShared(t, c, db, nil, desc, shareKeyOf(desc), d)
		if d.describes.Load() != 0 || d.last(t).args != 3 {
			t.Fatalf("described %d times, sent %+v", d.describes.Load(), d.last(t))
		}
	})
	t.Run("CockroachDB", func(t *testing.T) {
		t.Parallel()
		d, db, pg := shareFixture(t, VerbSelect)
		desc := RegisterDescriptor(EngineCockroachDB, &QueryDescriptor{Name: "Crdb", StmtVerb: VerbSelect,
			SharedParams: pg.SharedParams, Segments: pg.Segments, Slots: pg.Slots})
		runShared(t, NewStmtCache(), db, nil, desc, shareKeyOf(desc), d)
		if d.describes.Load() != 0 || d.last(t).args != 3 {
			t.Fatalf("described %d times, sent %+v", d.describes.Load(), d.last(t))
		}
	})
	t.Run("CockroachDB behind a PostgreSQL package", func(t *testing.T) {
		t.Parallel()
		d, db, desc := shareFixture(t, VerbSelect)
		d.version = "CockroachDB CCL v25.2.0"
		c := NewStmtCache()
		runShared(t, c, db, nil, desc, shareKeyOf(desc), d)
		runShared(t, c, db, nil, desc, shareKeyOf(desc), d)
		if d.describes.Load() != 0 || d.versions.Load() != 1 || d.last(t).args != 3 || c.Stats().ShareDescribes != 0 {
			t.Fatalf("described %d times, asked the version %d times, sent %+v", d.describes.Load(), d.versions.Load(), d.last(t))
		}
		other := RegisterDescriptor(EnginePostgres, &QueryDescriptor{Name: "Other", StmtVerb: VerbSelect,
			SharedParams: desc.SharedParams, Segments: desc.Segments, Slots: desc.Slots})
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		runShared(t, c, db, NewTxStmtCache(tx), other, shareKeyOf(other), d)
		if d.describes.Load() != 0 || d.versions.Load() != 1 {
			t.Fatal("described in a transaction on CockroachDB")
		}
	})
	t.Run("the version cannot be read", func(t *testing.T) {
		t.Parallel()
		d, db, desc := shareFixture(t, VerbSelect)
		d.versionErr = errors.New("version")
		c := NewStmtCache()
		runShared(t, c, db, nil, desc, shareKeyOf(desc), d)
		d.versionErr = nil
		runShared(t, c, db, nil, desc, shareKeyOf(desc), d)
		if d.versions.Load() != 4 || d.describes.Load() != 1 || d.last(t).args != 2 { // asked by each of the three failed calls, then once
			t.Fatalf("asked %d times, described %d times, sent %+v", d.versions.Load(), d.describes.Load(), d.last(t))
		}
	})
	for name, rows := range map[string]driver.Rows{
		"a version that cannot be scanned": &shareRows{col: "version", vals: []driver.Value{nil}},
		"a broken stream":                  errRows{},
	} {
		if _, err := NewStmtCache().describesOn(ctx, failingSession{rows: rows}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	t.Run("one active mention", func(t *testing.T) {
		t.Parallel()
		d, db, _ := shareFixture(t, VerbSelect)
		desc := RegisterDescriptor(EnginePostgres, &QueryDescriptor{
			Name: "Opt", StmtVerb: VerbSelect, SharedParams: 1,
			Segments: []string{"SELECT n FROM t WHERE a = ", " ", ""},
			Slots: []Slot{{Kind: SlotScalar, Param: 1}, {Kind: SlotOptBlock, FlagBit: 0, Inner: &QueryDescriptor{
				Segments: []string{"AND b = ", ""}, Slots: []Slot{{Kind: SlotScalar, Param: 1}},
			}}},
		})
		c := NewStmtCache()
		if _, err := c.Exec(ctx, db, nil, false, shareKeyOf(desc), desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 1); err != nil {
			t.Fatal(err)
		}
		if d.describes.Load() != 0 {
			t.Fatalf("described a shape with one mention")
		}
		on := RenderInput{FlagMask: 1}
		if _, err := c.Exec(ctx, db, nil, false, MakeVariantKey(desc.StmtID, 0, 1, 0), desc.StmtID, 0, 0, nil, DialectDollar, desc, &on, 1, 1); err != nil {
			t.Fatal(err)
		}
		if got := d.last(t); got != (sentStmt{"SELECT n FROM t WHERE a = $1 AND b = $1", 1}) || d.describes.Load() != 1 {
			t.Fatalf("sent %+v after %d describes", got, d.describes.Load())
		}
	})
	t.Run("no connection", func(t *testing.T) {
		t.Parallel()
		_, _, desc := shareFixture(t, VerbSelect)
		c := NewStmtCache()
		dec, err := c.shareDecisionFor(ctx, nil, nil, shareKeyOf(desc), DialectDollar, desc, &RenderInput{})
		if err != nil || dec != unshared || c.lookupShare(shareKey{key: shareKeyOf(desc)}) != nil {
			t.Fatalf("decision %+v, %v; want unshared and nothing cached", dec, err)
		}
		if dec, _ := (*StmtCache)(nil).shareDecisionFor(ctx, nil, nil, shareKeyOf(desc), DialectDollar, desc, &RenderInput{}); dec != nil {
			t.Fatal("a nil cache decided")
		}
		if dec, _ := c.shareDecisionFor(ctx, nil, nil, shareKeyOf(desc), DialectQuestion, desc, &RenderInput{}); dec != nil {
			t.Fatal("the ? dialect decided")
		}
	})
}

// A decision that changes (the descriptions were dropped after a schema change) never serves the prepared
// statement of the other one from a fast slot.
func TestShareFastSlotFollowsTheDecision(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, db, desc := shareFixture(t, VerbSelect)
	c := NewStmtCache(WithPrepared(true))
	var slot atomic.Pointer[ManagedStmt]
	key := shareKeyOf(desc)
	ms := &ManagedStmt{text: "shared", share: 1}
	ms.refs.Store(1)
	slot.Store(ms)
	got, _, err := c.Resolve(ctx, db, nil, true, key, desc.StmtID, 0, 0, &slot, DialectDollar, desc, &RenderInput{})
	if err != nil {
		t.Fatal(err)
	}
	if got == ms {
		t.Fatal("the fast slot served the shared statement to an unshared call")
	}
	if got, _, _ := c.Resolve(ctx, db, nil, true, key.withShare(1), desc.StmtID, 0, 0, &slot, DialectDollar, desc, &RenderInput{Share: 1}); got != ms {
		t.Fatal("the fast slot did not serve the shared call")
	}
}

// A decision that leaves out an argument the call does not have is an internal error, not a wrong binding.
func TestShareCallChecksTheArguments(t *testing.T) {
	t.Parallel()
	_, db, desc := shareFixture(t, VerbSelect)
	c := NewStmtCache()
	k := shareKey{key: shareKeyOf(desc)}
	c.storeShare(c.paramTypesEpoch(), k, &shareDecision{mask: 1, drops: []int32{5}})
	if _, err := c.shareCall(context.Background(), db, nil, shareKeyOf(desc), DialectDollar, desc, &RenderInput{}, []any{1, 1, 2}); err == nil || !strings.Contains(err.Error(), "internal error") {
		t.Fatalf("err = %v", err)
	}
	c.forgetParamTypes()
	if c.lookupShare(k) != nil {
		t.Fatal("forgetParamTypes kept the decision")
	}
	c.storeShare(0, k, unshared) // asked for before the descriptions were dropped
	if c.lookupShare(k) != nil {
		t.Fatal("a late decision was cached")
	}
}

// shareDescriber answers each statement with typeOf of each of its $N.
type shareDescriber func(sql string, n int) string

func (f shareDescriber) DescribeParams(_ context.Context, sqls []string) ([][]string, error) {
	out := make([][]string, len(sqls))
	for i, s := range sqls {
		for _, n := range placeholderNums(s) {
			out[i] = append(out[i], f(s, n))
		}
	}
	return out, nil
}

// The single-round-trip path shares what the server's types allow and sends the arguments without the
// repeats; it restores them for a batch rendered again; without a describer it shares nothing; an operation
// with condition columns keeps one placeholder per mention.
func TestShareWirePath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, _, desc := shareFixture(t, VerbSelect)
	op := func() PipelineOp {
		return PipelineOp{Desc: desc, StmtID: desc.StmtID, Key: shareKeyOf(desc), Args: []any{7, 7, 8}, Decorators: OpDecorators{AssertRows: -1}}
	}
	alike := shareDescriber(func(string, int) string { return "int8" })
	differ := shareDescriber(func(_ string, n int) string { return []string{"", "float4", "float8", "int8"}[n] })
	for _, tc := range []struct {
		name string
		d    paramDescriber
		ops  []PipelineOp
		sql  string
		args []any
	}{
		{"alike", alike, []PipelineOp{op()}, "SELECT n FROM t WHERE a = $1 AND b = $1 AND c = $2", []any{7, 8}},
		{"differ", differ, []PipelineOp{op()}, "SELECT n FROM t WHERE a = $1 AND b = $2 AND c = $3", []any{7, 7, 8}},
		{"no describer", nil, []PipelineOp{op()}, "SELECT n FROM t WHERE a = $1 AND b = $2 AND c = $3", []any{7, 7, 8}},
	} {
		cache := NewStmtCache()
		for round := range 2 {
			if err := renderPipelineBatch(ctx, tc.d, DialectDollar, cache, nil, tc.ops); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got := tc.ops[0]; got.SQL != tc.sql || !slices.Equal(got.Args, tc.args) {
				t.Fatalf("%s round %d: %q %v, want %q %v", tc.name, round, got.SQL, got.Args, tc.sql, tc.args)
			}
		}
		dropCondArgs(tc.ops)
		if !slices.Equal(tc.ops[0].Args, []any{7, 7, 8}) {
			t.Fatalf("%s: restored %v", tc.name, tc.ops[0].Args)
		}
	}
	opt := RegisterDescriptor(EnginePostgres, &QueryDescriptor{
		Name: "WireOpt", StmtVerb: VerbSelect, SharedParams: 1,
		Segments: []string{"SELECT n FROM t WHERE a = ", "", ""},
		Slots: []Slot{{Kind: SlotScalar, Param: 1}, {Kind: SlotOptBlock, Inner: &QueryDescriptor{
			Segments: []string{" AND b = ", ""}, Slots: []Slot{{Kind: SlotScalar, Param: 1}},
		}}},
	})
	d := &fakeDescriber{}
	ops := []PipelineOp{{Desc: opt, StmtID: opt.StmtID, Key: shareKeyOf(opt), Args: []any{7}, Decorators: OpDecorators{AssertRows: -1}}}
	if err := renderPipelineBatch(ctx, d, DialectDollar, NewStmtCache(), nil, ops); err != nil || ops[0].SQL != "SELECT n FROM t WHERE a = $1" || d.calls != 0 {
		t.Fatalf("one active mention: %q, %v, %d describes", ops[0].SQL, err, d.calls)
	}
	colOp := op()
	colOp.Input.ColPreds = []ColPred{{SQL: "n > " + string(rune(PredMarker)), Args: []any{0}}}
	if colOp.sharesParams() {
		t.Fatal("an operation with condition columns shares")
	}
}

// A describe inside a nested transaction waits for its savepoint; one that cannot be set fails the statement
// as it would have failed without a describe, and nothing is prepared.
func TestShareDescribeWaitsForTheLevel(t *testing.T) {
	t.Parallel()
	_, _, desc := shareFixture(t, VerbSelect)
	e := newLogEnv(t, &logDriver{})
	e.drv.failOn(sp1, errSavepoints)
	_ = e.inTx(func(tx *Tx) error {
		return e.nested(tx, func(in *Tx) error {
			_, err := in.cache.Exec(context.Background(), in.db, in.tc, false, shareKeyOf(desc), desc.StmtID, 0, 0, nil, DialectDollar, desc, &RenderInput{}, 1, 1, 2)
			if !errors.Is(err, errSavepoints) {
				t.Errorf("Exec: %v", err)
			}
			return nil
		})
	})
	for _, entry := range e.drv.entries() {
		if strings.HasPrefix(entry, "PREPARE") {
			t.Fatalf("described without the savepoint: %v", e.drv.entries())
		}
	}
}

// The gate: a group shares when every mention has the same known type.
func TestShareMask(t *testing.T) {
	t.Parallel()
	var m shareMentions
	m[0] = []int32{1, 3}    // int8, int8
	m[1] = []int32{2, 4}    // text, varchar
	m[2] = []int32{5}       // one mention
	m[3] = []int32{6, 7}    // unnamed
	m[4] = []int32{1, 9}    // beyond the description
	m[5] = []int32{1, 3, 8} // int8, int8, int4
	types := []string{"int8", "text", "int8", "varchar", "int8", "", "", "int4"}
	if got := shareMask(&m, types); got != 1 {
		t.Fatalf("shareMask = %b, want only group 0", got)
	}
	if d := decide(1, &m); !slices.Equal(d.drops, []int32{2}) {
		t.Fatalf("decide drops %v", d.drops)
	}
	if decide(0, &m) != unshared {
		t.Fatal("decide(0) is not unshared")
	}
}

// The share groups of composed queries follow the statement's; the ones beyond the 64-bit mask keep one
// placeholder per mention.
func TestShareGroupsBeyondTheMask(t *testing.T) {
	t.Parallel()
	twice := func(param, shared uint8) *QueryDescriptor {
		return &QueryDescriptor{SharedParams: shared, Segments: []string{"a = ", " AND b = ", ""},
			Slots: []Slot{{Kind: SlotScalar, Param: param}, {Kind: SlotScalar, Param: param}}}
	}
	sub := twice(1, 1)
	root := twice(maxShareGroups, maxShareGroups)
	root.Segments = []string{"a = ", " AND b = ", " AND (", ")"}
	root.Slots = append(root.Slots, Slot{Kind: SlotQuery})
	root.NumSubs = 1
	in := RenderInput{Subs: []Query{{desc: sub}}, Share: ^uint64(0)}
	if got := BuildComposedSQL(root, &in, DialectDollar); got != "a = $1 AND b = $1 AND (a = $2 AND b = $3)" {
		t.Fatalf("got %s", got)
	}
	if !mayShare(&QueryDescriptor{NumSubs: 1}, &RenderInput{Subs: []Query{{desc: sub}}}) || mayShare(nil, &in) {
		t.Fatal("mayShare")
	}
}

// The failures of a sequential describe: a pool that cannot give a connection, a description that cannot be
// read. The statement runs unshared.
func TestShareDescribeReadFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("closed pool", func(t *testing.T) {
		t.Parallel()
		_, db, desc := shareFixture(t, VerbSelect)
		_ = db.Close()
		c := NewStmtCache()
		if d, err := c.shareDecisionFor(ctx, db, nil, shareKeyOf(desc), DialectDollar, desc, &RenderInput{}); err != nil || d != unshared {
			t.Fatalf("%v %v", d, err)
		}
	})
	for _, tc := range []struct {
		name string
		s    sqlSession
	}{
		{"query", failingSession{queryErr: errors.New("query")}},
		{"scan", failingSession{rows: &shareRows{col: "t", vals: []driver.Value{nil}}}},
		{"rows", failingSession{rows: errRows{}}},
	} {
		if _, err := describeByPrepare(ctx, tc.s, "SELECT $1"); err == nil {
			t.Errorf("%s: no error", tc.name)
		}
	}
	if err := observeShareErr(nil, &QueryDescriptor{}, &establishError{errSavepoints}); err != errSavepoints {
		t.Fatalf("observeShareErr = %v", err)
	}
	if e := (&establishError{errSavepoints}); e.Error() != errSavepoints.Error() || !errors.Is(e, errSavepoints) {
		t.Fatal("establishError does not wrap")
	}
}

// failingSession prepares, then answers the read of the description with queryErr or rows.
type failingSession struct {
	queryErr error
	rows     driver.Rows
}

func (s failingSession) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	return driver.RowsAffected(0), nil
}

func (s failingSession) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	return sql.OpenDB(rowsConnector{s.rows}).QueryContext(ctx, q, args...)
}

type rowsConnector struct{ rows driver.Rows }

func (c rowsConnector) Connect(context.Context) (driver.Conn, error) { return rowsConn(c), nil }
func (c rowsConnector) Driver() driver.Driver                        { return nil }

type rowsConn rowsConnector

func (c rowsConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("no statements") }
func (c rowsConn) Close() error                        { return nil }
func (c rowsConn) Begin() (driver.Tx, error)           { return nil, errors.New("no transactions") }
func (c rowsConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return c.rows, nil
}

type errRows struct{}

func (errRows) Columns() []string         { return []string{"t"} }
func (errRows) Close() error              { return nil }
func (errRows) Next([]driver.Value) error { return errors.New("broken stream") }
