package integration

// A statement whose bound parameters pass the engine's limit (65,535 on every server engine: PostgreSQL,
// CockroachDB, MySQL, MariaDB and TiDB) fails with a *sqlgen.CollectionTooLargeError before anything is sent,
// on every driver and path: the database/sql driver, pgxwire and mysqlwire, each sequential and pipelined, a
// pipeline's condition parameters counted. At the limit it runs, and so does the next call on the same pool,
// also when padding its lists would pass the limit (they are then sent as they are).

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

// paramLimitAPI runs the statements of the test on one pool and returns their errors.
type paramLimitAPI struct {
	two      func(ctx context.Context, ids, orgs []int64) error // CountByTwoLists
	one      func(ctx context.Context, ids []int64) error       // CountByIDs
	pipeTwo  func(ctx context.Context, ids, orgs []int64, tx bool) error
	pipeCond func(ctx context.Context, ids []int64) error // ItemsByIDs and a condition of one parameter
	stats    func() sqlgen.CacheStats
}

func pgParamLimitAPI(q *pgq.Queries) paramLimitAPI {
	return paramLimitAPI{
		two: func(ctx context.Context, ids, orgs []int64) error {
			_, err := q.CountByTwoLists(ctx, ids, orgs, 0)
			return err
		},
		one: func(ctx context.Context, ids []int64) error { _, err := q.CountByIDs(ctx, ids, 0); return err },
		pipeTwo: func(ctx context.Context, ids, orgs []int64, tx bool) error {
			build := func(p *pgq.Pipeline) { p.CountOrgItems(1); p.CountByTwoLists(ids, orgs, 0) }
			if tx {
				return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { build(p); return nil })
			}
			p := q.Pipeline(ctx)
			build(p)
			return p.Flush()
		},
		pipeCond: func(ctx context.Context, ids []int64) error {
			p := q.Pipeline(ctx)
			f := p.ItemsByIDs(ids)
			p.If(pgq.ItemsByIDsWhere(f).ScoreAtLeast(1), func(p *pgq.Pipeline) { p.CountOrgItems(1) })
			return p.Flush()
		},
		stats: q.CacheStats,
	}
}

func myParamLimitAPI(q *myq.Queries) paramLimitAPI {
	return paramLimitAPI{
		two: func(ctx context.Context, ids, orgs []int64) error {
			_, err := q.CountByTwoLists(ctx, ids, orgs, 0)
			return err
		},
		one: func(ctx context.Context, ids []int64) error { _, err := q.CountByIDs(ctx, ids, 0); return err },
		pipeTwo: func(ctx context.Context, ids, orgs []int64, tx bool) error {
			build := func(p *myq.Pipeline) { p.CountOrgItems(1); p.CountByTwoLists(ids, orgs, 0) }
			if tx {
				return q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error { build(p); return nil })
			}
			p := q.Pipeline(ctx)
			build(p)
			return p.Flush()
		},
		pipeCond: func(ctx context.Context, ids []int64) error {
			p := q.Pipeline(ctx)
			f := p.ItemsByIDs(ids)
			p.If(myq.ItemsByIDsWhere(f).ScoreAtLeast(1), func(p *myq.Pipeline) { p.CountOrgItems(1) })
			return p.Flush()
		},
		stats: q.CacheStats,
	}
}

func TestRealEngineParamLimit(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		const limit = 65535 // the server's own: 65536 placeholders fail on each engine
		seq := func(n int) []int64 {
			s := make([]int64, n)
			for i := range s {
				s[i] = int64(i + 1)
			}
			return s
		}
		var wireDB *sql.DB
		apis := map[string]paramLimitAPI{}
		if e.isPG() {
			wireDB = openWire(t, e.dsn, true)
			for name, d := range map[string]*sql.DB{"driver": db, "pgxwire": wireDB} {
				q := pgq.New(d)
				t.Cleanup(func() { _ = q.Close() })
				apis[name] = pgParamLimitAPI(q)
			}
		} else {
			wireDB = openMyWire(t, e.dsn, true)
			for name, d := range map[string]*sql.DB{"driver": db, "mysqlwire": wireDB} {
				q := myq.New(d)
				t.Cleanup(func() { _ = q.Close() })
				apis[name] = myParamLimitAPI(q)
			}
		}
		wireDB.SetMaxOpenConns(1) // a refused call must leave the one connection usable

		for path, api := range apis {
			const kindOne, two = "a kind: one statement is never chunked", "CountByTwoLists"
			past := map[string]struct {
				err          error
				stmt, reason string
				items        int
			}{
				"two lists":            {api.two(ctx, seq(limit), seq(1)), two, kindOne, limit + 2},
				"one list":             {api.one(ctx, seq(limit)), "CountByIDs", kindOne, limit + 1},
				"pipeline":             {api.pipeTwo(ctx, seq(limit), seq(1), false), two, kindOne, limit + 2},
				"PipelineTx":           {api.pipeTwo(ctx, seq(limit), seq(1), true), two, kindOne, limit + 2},
				"pipeline's condition": {api.pipeCond(ctx, seq(limit)), "ItemsByIDs", "it uses ORDER BY", limit + 1},
			}
			for name, c := range past {
				var tl *sqlgen.CollectionTooLargeError
				if !errors.As(c.err, &tl) || !tl.Params || tl.Limit != limit || tl.Items != c.items ||
					tl.Statement != c.stmt || tl.Reason != c.reason {
					t.Errorf("%s, %s: err = %+v, want the *sqlgen.CollectionTooLargeError of %s, %d parameters",
						path, name, c.err, c.stmt, c.items)
				}
			}
			at := map[string]error{
				"two lists":            api.two(ctx, seq(limit-2), seq(1)),
				"one list":             api.one(ctx, seq(limit-1)),
				"pipeline":             api.pipeTwo(ctx, seq(limit-2), seq(1), false),
				"PipelineTx":           api.pipeTwo(ctx, seq(limit-2), seq(1), true),
				"pipeline's condition": api.pipeCond(ctx, seq(limit-1)),
				// 513 orgs padded to 1024 would pass the limit by 511
				"two lists, padding past the limit": api.two(ctx, seq(limit-1-513), seq(513)),
				"pipeline, padding past the limit":  api.pipeTwo(ctx, seq(limit-1-513), seq(513), false),
			}
			for name, err := range at {
				if err != nil {
					t.Errorf("%s, %s at the limit: %v", path, name, err)
				}
			}
			if e.isPG() {
				continue // the text of limit $N placeholders exceeds the cache's 256 KB per statement: never prepared
			}
			// Hot at the limit (MySQL family), the statement's method still runs, and the cache counts it a
			// prepared hit each call: the driver runs it as a *sql.Stmt the server prepared with limit
			// placeholders; mysqlwire prepares it in-band or, when the server refuses, sends it as text.
			hot := false
			for i := 0; i < 4 && !hot; i++ {
				before := api.stats().PreparedHits
				if err := api.two(ctx, seq(limit-2), seq(1)); err != nil {
					t.Fatalf("%s, hot method at the limit: %v", path, err)
				}
				hot = api.stats().PreparedHits-before == 1
			}
			if !hot {
				t.Errorf("%s: the method at the limit never ran prepared: %+v", path, api.stats())
			}
		}
		if e.isPG() {
			return
		}
		// Hot at the limit, a pipeline on mysqlwire still runs (on a fresh cache both operations turn hot on
		// their second use). Whether the connection prepares the operation at the limit or sends it as text
		// is mysqlwire's choice: MySQL 8.4 overruns its thread stack on a SET of ~30,000 session variables.
		q := myq.New(wireDB)
		t.Cleanup(func() { _ = q.Close() })
		fresh := myParamLimitAPI(q)
		for i := range 3 {
			if err := fresh.pipeTwo(ctx, seq(limit-2), seq(1), false); err != nil {
				t.Fatalf("mysqlwire, pipeline %d at the limit: %v", i, err)
			}
		}
	})
}
