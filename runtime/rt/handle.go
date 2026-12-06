package rt

// The state behind the handles of package runtime (runtime.DB, runtime.Tx), and what generated code reads
// from them. A DB owns one statement cache for every generated package that runs on it. A Tx is the scope of
// one transaction: of a DB's InTx, which keeps the scope as a field of the Tx, or of a transaction the caller
// began (Join), which shares it through the process-wide registry (txscope.go) with every other view of that
// *sql.Tx.
//
// The types have no exported methods: runtime.DB and runtime.Tx embed them, and would hand every such
// method to applications. Package runtime calls the functions below.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
)

// Handle is what the statements of a generated package run on: a *runtime.DB or a *runtime.Tx. It is sealed:
// only they implement it, through the DB or Tx they embed.
type Handle interface{ target() Target }

// Target is what a Handle runs a statement with. Used by generated code, which passes the fields to the
// StmtCache's Query, QueryRow and Exec (with prepared statements on: a cache made WithPrepared(false) never
// prepares, whatever a caller passes) and to NewPipeline.
type Target struct {
	DB      *sql.DB
	Cache   *StmtCache
	TxCache *TxStmtCache // nil outside a transaction
}

// TargetOf returns what h runs statements with. A nil or zero handle panics.
func TargetOf(h Handle) Target {
	if h == nil {
		panic("sqlgen: a nil runtime.Handle: pass the *runtime.DB of runtime.Open, or the *runtime.Tx of its InTx or Join")
	}
	return h.target()
}

// DB is the state of a runtime.DB.
type DB struct {
	db    *sql.DB
	cache *StmtCache
}

// OpenDB is runtime.Open: db with a statement cache of its own, which also holds the fast slots of the
// statements registered so far (see StmtCache.Slot).
func OpenDB(db *sql.DB, opts []CacheOption) DB {
	if db == nil {
		panic("sqlgen: Open of a nil *sql.DB")
	}
	cache := NewStmtCache(opts...)
	cache.slots = make([]atomic.Pointer[ManagedStmt], slotTableLen(lastStmtID()))
	return DB{db: db, cache: cache}
}

func (d *DB) check() {
	if d == nil || d.cache == nil {
		panic("sqlgen: a nil or zero *runtime.DB: make it with runtime.Open")
	}
}

func (d *DB) target() Target {
	d.check()
	return Target{DB: d.db, Cache: d.cache}
}

// maxSlots bounds the fast-slot table of a DB: the ids a cache key holds exactly.
const maxSlots = 1 << 15

// slotTableLen is the length of a table indexed by the StmtIDs up to last (ids start at 1).
func slotTableLen(last uint32) int { return int(min(uint64(last)+1, maxSlots)) }

// lastStmtID is the latest StmtID RegisterDescriptor gave out.
func lastStmtID() uint32 {
	descriptorIDs.Lock()
	defer descriptorIDs.Unlock()
	return descriptorIDs.next
}

// Slot returns the fast slot of statement stmtID in the table of a DB's cache, and nil when the cache has none
// (a cache not made by runtime.Open, or a statement registered after it was): the statement is then looked up
// like any other. Generated code passes it only for a statement that renders one SQL text for every call
// (through FastSlot when a column mask can change it).
func (c *StmtCache) Slot(stmtID uint32) *atomic.Pointer[ManagedStmt] {
	if c == nil || uint64(stmtID) >= uint64(len(c.slots)) {
		return nil
	}
	return &c.slots[stmtID]
}

// Slot is the fast slot of statement stmtID in the cache of the DB p runs on (StmtCache.Slot), for the
// generated functions that queue on a pipeline.
func (p *Pipeline) Slot(stmtID uint32) *atomic.Pointer[ManagedStmt] { return p.cache.Slot(stmtID) }

// DBStats is runtime.DB's CacheStats.
func DBStats(d *DB) CacheStats {
	d.check()
	return d.cache.Stats()
}

// DBClose is runtime.DB's Close: it closes the statement cache, not the *sql.DB.
func DBClose(d *DB) error {
	d.check()
	return d.cache.Close()
}

// DBPipeline is runtime.DB's Pipeline: build queues operations on a pipeline outside any transaction of the
// caller, which then runs atomically, in one round trip where the connection allows it. Nothing is sent when
// build fails or does not return. There is no retry.
func DBPipeline(ctx context.Context, d *DB, build func(*Pipeline) error) error {
	d.check()
	p := NewPipeline(ctx, d.db, d.cache, nil, true, 0)
	if err := p.buildWith(build); err != nil {
		return err
	}
	return p.Flush()
}

// DBPipelineTx is runtime.DB's PipelineTx (RunPipelineTx on a transaction of its own).
func DBPipelineTx(ctx context.Context, d *DB, opts []TxOption, build func(*Pipeline) error) error {
	d.check()
	return RunPipelineTx(ctx, d.db, d.cache, nil, true, 0, nil, opts, build)
}

// DBInTx is runtime.DB's InTx: attempt runs in a transaction the runtime begins, commits and rolls back, and
// is run again, in a new one, under WithTxRetry. The scope is a field of the Tx attempt is given, so no
// process-wide state is involved; the Tx refuses all work once the attempt ended.
func DBInTx(ctx context.Context, d *DB, opts []TxOption, attempt func(Tx) error) error {
	d.check()
	cfg, txOpts, err := txSettings(nil, opts)
	if err != nil {
		return err
	}
	return runManaged(ctx, d.db, txOpts, cfg.RetryPolicy, newFieldTxStmtCache, func(tc *TxStmtCache) error {
		return attempt(Tx{db: d.db, cache: d.cache, tc: tc})
	})
}

// Tx is the state of a runtime.Tx.
type Tx struct {
	db     *sql.DB
	cache  *StmtCache
	tc     *TxStmtCache
	joined bool // the caller began the transaction and ends it
}

// JoinTx is runtime.DB's Join: the scope of tx, a transaction the caller began, shared with every other view
// of it. It panics on a nil tx, and on one begun on another *sql.DB than d's.
func JoinTx(d *DB, tx *sql.Tx) Tx {
	d.check()
	if tx == nil {
		panic("sqlgen: Join of a nil *sql.Tx")
	}
	if foreignTx(d.db, tx) {
		panic("sqlgen: Join of a *sql.Tx begun on another *sql.DB than the handle's: begin it on the *sql.DB given to runtime.Open")
	}
	return Tx{db: d.db, cache: d.cache, tc: NewTxStmtCache(tx), joined: true}
}

// txOwner is the index in database/sql's Tx of the *sql.DB it was begun on, -1 should a Go release no longer
// have it there (TestJoinRefusesAForeignTx fails then). database/sql has no way to ask.
var txOwner = func() int {
	f, ok := reflect.TypeFor[sql.Tx]().FieldByName("db")
	if !ok || len(f.Index) != 1 || f.Type != reflect.TypeFor[*sql.DB]() {
		return -1
	}
	return f.Index[0]
}()

// foreignTx reports whether tx is known to have been begun on another *sql.DB than db. Preparing db's
// statements on such a transaction fails, but only for those promoted to prepared ones, after warm-up.
func foreignTx(db *sql.DB, tx *sql.Tx) bool {
	if txOwner < 0 {
		return false
	}
	owner := reflect.ValueOf(tx).Elem().Field(txOwner).Pointer() // reading an unexported field is allowed
	return owner != 0 && owner != reflect.ValueOf(db).Pointer()
}

func (t *Tx) check() {
	if t == nil || t.tc == nil {
		panic("sqlgen: a nil or zero *runtime.Tx: use the one InTx or Join of a *runtime.DB gives")
	}
}

func (t *Tx) target() Target {
	t.check()
	return Target{DB: t.db, Cache: t.cache, TxCache: t.tc}
}

// errTxExpired is what a transaction's scope refuses work with once the callback of the InTx that manages it
// returned, and a runtime.Tx once it was closed.
var errTxExpired = fmt.Errorf("sqlgen: the transaction can no longer be used (its InTx callback returned, or the *runtime.Tx was closed): %w", sql.ErrTxDone)

// TxRun is runtime.Tx's Run: build queues operations on a pipeline that then runs inside the transaction.
// It is a flush like any other for the scope (Pipeline.Flush): in a transaction InTx manages, a run that
// fails, or that build leaves by panicking, makes it rollback-only.
func TxRun(ctx context.Context, t *Tx, build func(*Pipeline)) (err error) {
	t.check()
	if err := t.tc.enter(); err != nil {
		t.tc.runRefused(err)
		return err
	}
	defer t.tc.leave() // after a failure of the run is recorded
	if build == nil {
		t.tc.pipelineFailed(ErrNilArgument)
		return ErrNilArgument
	}
	p := NewPipeline(ctx, t.db, t.cache, t.tc, true, 0)
	returned := false
	defer func() {
		if !returned {
			p.finish(errDidNotReturn)
			t.tc.pipelineFailed(nil)
		}
	}()
	build(p)
	err = p.flush()
	returned = true
	if err == nil {
		err = t.tc.doomed() // nothing was queued, or build swallowed what doomed the transaction
	}
	return err
}

// TxSQL is runtime.Tx's SQL. From the first call on, the scope of an InTx transaction is also registered under
// the *sql.Tx, so that a view made from it (WithTx, Join) shares the scope: its failures doom the
// transaction, and a doomed transaction refuses it.
func TxSQL(t *Tx) *sql.Tx {
	t.check()
	if !t.joined {
		t.tc.publish()
	}
	return t.tc.Tx()
}

// TxInTx is runtime.Tx's InTx: attempt runs in a nested transaction of t, whose Tx it is given.
func TxInTx(ctx context.Context, t *Tx, attempt func(Tx) error) error {
	t.check()
	return t.tc.nest(ctx, nestScope, func(tc *TxStmtCache) error {
		return attempt(Tx{db: t.db, cache: t.cache, tc: tc})
	})
}

// TxClose is runtime.Tx's Close: it releases the statements a joined Tx holds. The Tx of an InTx attempt is
// ended by InTx.
func TxClose(t *Tx) error {
	t.check()
	if !t.joined {
		return InvalidArgument("Close was called on the *runtime.Tx of an InTx callback: InTx ends it")
	}
	t.tc.expired.Store(true)
	return t.tc.Close()
}

// errDidNotReturn is what the futures of a pipeline report whose build callback panicked (or left through
// runtime.Goexit).
var errDidNotReturn = errors.New("sqlgen: the callback that built the pipeline did not return")
