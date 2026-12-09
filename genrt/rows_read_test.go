package genrt

// What the way a statement's rows end says about the transaction InTx is about to commit.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

// faultyDB is a database whose statement can be refused before it is sent, fail, or fail while its result of at
// most one row is read or drained.
type faultyDB struct {
	argErr   error // the argument is refused: nothing is sent
	queryErr error // the answer in place of a result
	rowErr   error // met in place of the first row
	closeErr error // met draining what is left, which closing the rows does
	empty    bool

	commits atomic.Int64
	closed  chan struct{} // closed when the rows are
	once    sync.Once
}

func (d *faultyDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *faultyDB) Driver() driver.Driver                        { return nil }
func (d *faultyDB) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("no prepare") }
func (d *faultyDB) Close() error                                 { return nil }
func (d *faultyDB) Begin() (driver.Tx, error)                    { return faultyTx{d}, nil }
func (d *faultyDB) CheckNamedValue(*driver.NamedValue) error     { return d.argErr }

// ExecContext answers the runtime's question to SQLite, whether the transaction is still open.
func (d *faultyDB) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, errors.New("cannot start a transaction within a transaction")
}

func (d *faultyDB) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if d.queryErr != nil {
		return nil, d.queryErr
	}
	return &faultyRows{d: d, done: d.empty}, nil
}

type faultyTx struct{ d *faultyDB }

func (t faultyTx) Commit() error   { t.d.commits.Add(1); return nil }
func (t faultyTx) Rollback() error { return nil }

type faultyRows struct {
	d    *faultyDB
	done bool
}

func (r *faultyRows) Columns() []string { return []string{"n"} }

func (r *faultyRows) Close() error {
	r.d.once.Do(func() { close(r.d.closed) })
	return r.d.closeErr
}

func (r *faultyRows) Next(dest []driver.Value) error {
	if r.d.rowErr != nil {
		return r.d.rowErr
	}
	if r.done {
		return io.EOF
	}
	r.done, dest[0] = true, int64(1)
	return nil
}

func rowsDesc(engine Engine) *QueryDescriptor {
	return &QueryDescriptor{StmtID: 7, StmtVerb: VerbSelect, StaticSQL: "SELECT n", Segments: []string{"SELECT n"}, engine: engine}
}

// readers run a statement and read its rows as generated code does. each runs after every row of an iteration,
// with the means to end the statement's own context.
var readers = map[string]func(cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine, each func(cancel context.CancelFunc)) error{
	"one": func(cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine, _ func(context.CancelFunc)) error {
		row, ms, err := cache.QueryRow(context.Background(), db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectQuestion, rowsDesc(engine), &RenderInput{}, 1)
		if err != nil {
			return err
		}
		err = new(Call).EndRow(context.Background(), tc, engine, row, row.Scan(new(int64)))
		_ = ms.ms.Release()
		return err
	},
	"seq": func(cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine, each func(context.CancelFunc)) error {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rows, ms, err := cache.Query(ctx, db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectQuestion, rowsDesc(engine), &RenderInput{}, 1)
		if err != nil {
			return err
		}
		defer ReleaseRows(tc, engine, &rows, &ms, nil)
		for rows.Next() {
			if err := rows.Scan(new(int64)); err != nil {
				return err
			}
			if each != nil {
				each(cancel)
			}
		}
		err = rows.Err()
		ReleaseRows(tc, engine, &rows, &ms, nil)
		return err
	},
}

// cancelOnScan ends a context while the row is scanned into it.
type cancelOnScan struct{ cancel context.CancelFunc }

func (c cancelOnScan) Scan(any) error { c.cancel(); return nil }

// A single row whose statement's context ends while it is scanned: database/sql may then close the rows on its
// own, and Row.Scan returns nil whatever draining them said (MySQL's deadlock among it). InTx commits nothing on
// an engine that may have rolled the transaction back behind the rows, as a direct statement or in a Run.
func TestContextEndedWhileTheRowWasScanned(t *testing.T) {
	t.Parallel()
	readOne := map[string]func(ctx context.Context, cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine, into cancelOnScan) error{
		"statement": func(ctx context.Context, cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine, into cancelOnScan) error {
			row, ms, err := cache.QueryRow(ctx, db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectQuestion, rowsDesc(engine), &RenderInput{}, 1)
			if err != nil {
				return err
			}
			defer func() { _ = ms.ms.Release() }()
			return new(Call).EndRow(ctx, tc, engine, row, row.Scan(into))
		},
		"run": func(ctx context.Context, cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine, into cancelOnScan) error {
			p := NewPipeline(ctx, db, cache, tc, false, engine)
			QueueRow(p, 7, rowsDesc(engine), RenderInput{}, MakeVariantKey(7, 0, 0, 0), nil, nil, nil, func(r RowScanner, _ *int64) error { return r.Scan(into) })
			return p.Flush()
		},
	}
	for kind, read := range readOne {
		for _, engine := range []Engine{0, EngineMySQL, EngineMariaDB, EnginePostgres, EngineCockroachDB, EngineSQLite} {
			t.Run(fmt.Sprint(kind, " of engine ", engine), func(t *testing.T) {
				t.Parallel()
				d := &faultyDB{closed: make(chan struct{})}
				db := sql.OpenDB(d)
				t.Cleanup(func() { _ = db.Close() })
				cache := NewStmtCache(WithPrepared(false))
				t.Cleanup(func() { _ = cache.Close() })
				var scanned error
				err := RunTxWithRetry(context.Background(), db, nil, nil, nil, nil, func(tc *TxStmtCache) error {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					scanned = read(ctx, cache, db, tc, engine, cancelOnScan{cancel})
					return nil
				})
				if scanned != nil {
					t.Fatalf("the read: %v", scanned)
				}
				loses := engine == 0 || engine == EngineMySQL || engine == EngineMariaDB
				if loses != errors.Is(err, ErrTxRollbackOnly) || loses != errors.Is(err, context.Canceled) || loses == (d.commits.Load() == 1) {
					t.Errorf("InTx: %v, %d commits", err, d.commits.Load())
				}
			})
		}
	}
}

// MySQL, MariaDB and TiDB may roll the transaction back while they send rows and still accept its COMMIT: InTx sends none unless the database itself said how the result ended.
func TestHowRowsEndDecidesTheCommit(t *testing.T) {
	t.Parallel()
	deadlock, duplicate := numberError(1213), numberError(1062)
	losing := []Engine{EngineMySQL, EngineMariaDB}
	all := append([]Engine{EnginePostgres, EngineCockroachDB, EngineSQLite}, losing...)
	type verdict uint8
	const (
		commits verdict = iota
		unseen          // rollback only: what the rest of the result said is unknown
		aborted         // rollback only: the database aborted the transaction
	)
	cases := []struct {
		name    string
		db      func() *faultyDB
		readers []string
		engines []Engine
		each    func(d *faultyDB) func(context.CancelFunc)
		want    verdict // on a losing engine; every other one commits
	}{
		{name: "read to the end", db: func() *faultyDB { return &faultyDB{} }, engines: all},
		{name: "no row", db: func() *faultyDB { return &faultyDB{empty: true} }, engines: all},
		{name: "never sent", db: func() *faultyDB { return &faultyDB{argErr: errors.New("rejected by its Valuer")} }, engines: all},
		{name: "refused by the database", db: func() *faultyDB { return &faultyDB{queryErr: duplicate} }, engines: all},
		{name: "deadlock in place of the result", db: func() *faultyDB { return &faultyDB{queryErr: deadlock} }, engines: losing, want: aborted},
		{name: "the database's statement error among the rows", db: func() *faultyDB { return &faultyDB{rowErr: duplicate} }, engines: all},
		{name: "deadlock among the rows", db: func() *faultyDB { return &faultyDB{rowErr: deadlock} }, engines: losing, want: aborted},
		{name: "connection lost among the rows", db: func() *faultyDB { return &faultyDB{rowErr: io.ErrUnexpectedEOF} }, engines: losing, want: aborted},
		{name: "a row the driver cannot decode", db: func() *faultyDB {
			return &faultyDB{rowErr: errors.New("bad value for field"), closeErr: deadlock}
		}, engines: all, want: unseen},
		{name: "a driver's complaint that quotes the data", db: func() *faultyDB {
			return &faultyDB{rowErr: errors.New("invalid DATETIME value: Error 1062"), closeErr: deadlock}
		}, engines: all, want: unseen},
		{name: "the statement's context ends", db: func() *faultyDB { return &faultyDB{closeErr: deadlock} }, readers: []string{"seq"}, engines: all, want: unseen,
			each: func(d *faultyDB) func(context.CancelFunc) {
				return func(cancel context.CancelFunc) {
					cancel()
					<-d.closed // by database/sql, which drops what draining says
				}
			}},
	}
	for _, c := range cases {
		for reader, read := range readers {
			if c.readers != nil && !slices.Contains(c.readers, reader) {
				continue
			}
			for _, engine := range c.engines {
				t.Run(c.name+", "+reader+", "+engine.String(), func(t *testing.T) {
					t.Parallel()
					d := c.db()
					d.closed = make(chan struct{})
					db := sql.OpenDB(d)
					t.Cleanup(func() { _ = db.Close() })
					cache := NewStmtCache(WithPrepared(false))
					t.Cleanup(func() { _ = cache.Close() })
					var each func(context.CancelFunc)
					if c.each != nil {
						each = c.each(d)
					}
					var stmtErr error
					err := RunTxWithRetry(context.Background(), db, nil, nil, nil, nil, func(tc *TxStmtCache) error {
						stmtErr = read(cache, db, tc, engine, each)
						return nil // the callback carries on
					})
					want := c.want
					if !slices.Contains(losing, engine) {
						want = commits
					}
					if want == commits {
						if err != nil || d.commits.Load() != 1 {
							t.Fatalf("statement: %v; InTx: %v, %d commits", stmtErr, err, d.commits.Load())
						}
						return
					}
					if !errors.Is(err, ErrTxRollbackOnly) || !errors.Is(err, stmtErr) || errors.Is(err, ErrTxAborted) != (want == aborted) || d.commits.Load() != 0 {
						t.Fatalf("statement: %v; InTx: %v, %d commits", stmtErr, err, d.commits.Load())
					}
				})
			}
		}
	}
}
