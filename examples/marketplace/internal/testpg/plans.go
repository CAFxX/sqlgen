package testpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/runtime"
)

// What the server does for a query, measured: for tests that hold queries to plans whose work
// grows with the data they read, whatever the planner knows of that data.

// Knowledge is what the planner knows of a marketplace when it plans a query on it.
type Knowledge int

const (
	// Nothing: no table was ever analyzed.
	Nothing Knowledge = iota
	// Emptiness: the tables were analyzed while empty (a database that was just set up).
	Emptiness
	// Predecessors: the tables were analyzed with other marketplaces in them, and this one was
	// provisioned and filled after that.
	Predecessors
	// Everything: the tables were analyzed after the marketplace was filled.
	Everything
)

func (k Knowledge) String() string {
	return [...]string{"nothing", "emptiness", "predecessors", "everything"}[k]
}

// Marketplace seeds one marketplace of seed.Small's size (see MarketplaceOf).
func (d *DB) Marketplace(tb testing.TB, k Knowledge) seed.Tenant {
	tb.Helper()
	return d.MarketplaceOf(tb, k, seed.Small().ListingsPerSeller)
}

// MarketplaceOf seeds one marketplace of seed.Small's shape with listingsPerSeller listings for
// each seller, in a database of the test's own (Fresh), so that the planner knows of it what k
// says, and keeps it so: no table of the database is analyzed or vacuumed behind the test's back.
func (d *DB) MarketplaceOf(tb testing.TB, k Knowledge, listingsPerSeller int) seed.Tenant {
	tb.Helper()
	d.Freeze(tb)
	spec := seed.Small()
	spec.Tenants, spec.ListingsPerSeller = 1, listingsPerSeller
	seedOne := func(namespace string) seed.Tenant {
		spec.Namespace = namespace
		ts, err := seed.Run(context.Background(), d.Platform(tb, platform.RoleOperator), spec)
		if err != nil {
			tb.Fatal(err)
		}
		return ts[0]
	}
	switch k {
	case Nothing:
	case Emptiness:
		d.Analyze(tb)
	case Predecessors:
		seedOne("before-")
		d.Analyze(tb)
	case Everything:
		defer d.Analyze(tb)
	}
	return seedOne("shop-")
}

// Freeze keeps the server from analyzing or vacuuming a table of the database on its own, so that
// the planner knows of it only what the test has it Analyze. For a database of the test's own
// (Fresh).
func (d *DB) Freeze(tb testing.TB) {
	tb.Helper()
	d.owner(tb, `DO $$
		DECLARE t regclass;
		BEGIN
			FOR t IN SELECT oid FROM pg_class
				WHERE relkind = 'r' AND relowner = current_user::regrole
			LOOP
				EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled = false)', t);
			END LOOP;
		END $$`)
}

// Analyze has the planner sample every table as it is now (of an empty one, that it is empty). It
// runs as the owner: a role that owns neither a table nor the database, and lacks the MAINTAIN
// privilege on it (PostgreSQL 17 and later), only gets a warning that the table was skipped.
func (d *DB) Analyze(tb testing.TB) {
	tb.Helper()
	d.owner(tb, `VACUUM ANALYZE`)
}

func (d *DB) owner(tb testing.TB, statement string) {
	tb.Helper()
	if _, err := d.Open(tb, platform.RoleOwner, false).Exec(statement); err != nil {
		tb.Fatalf("testpg: %s: %v", statement, err)
	}
}

const (
	// WorkPerRow bounds the work of a statement by the rows of the marketplace it may read. The
	// statements do at most 80 units of work per row, whatever the planner knows; before they were
	// made independent of it, some did thousands per row, or ran out of time, in the states of
	// less knowledge.
	WorkPerRow = 150
	// PlanLimit cancels a statement that should have taken milliseconds.
	PlanLimit = 5 * time.Second
)

// ReadCase queues the reads of one use of a module.
type ReadCase func(p *runtime.Pipeline) error

// Rehearsal is the error a write case aborts its pipeline with (p.Abort(Rehearsal), queued last) to
// run its statements and leave the marketplace as it was: they are explained on the state they ran
// on, not on what they made of it (a checkout explained after it closed the cart reads no line).
var Rehearsal = errors.New("testpg: a rehearsal, rolled back")

// EachKnowledge runs fn, in parallel, for a marketplace that the planner knows each Knowledge of.
// run queues operations on a pipeline of the application's role (read: a read-only transaction;
// otherwise a write one, which changes the marketplace unless it ends with Rehearsal), and holds
// the SELECT statements the pipeline sent to WorkPerRow units of work per row of the marketplace.
// rowsQuery counts the rows the statements may touch for the tenant given as $1.
func EachKnowledge(t *testing.T, rowsQuery string, fn func(t *testing.T, d *DB, tn seed.Tenant,
	run func(name string, read bool, queue func(p *runtime.Pipeline)))) {
	t.Helper()
	for _, k := range []Knowledge{Nothing, Emptiness, Predecessors, Everything} {
		t.Run(k.String(), func(t *testing.T) {
			t.Parallel()
			d := Fresh(t)
			tn := d.Marketplace(t, k)
			var rows int
			err := d.Open(t, platform.RoleOperator, false).QueryRow(rowsQuery,
				int64(tn.ID)).Scan(&rows)
			if err != nil || rows == 0 {
				t.Fatalf("%d rows: %v", rows, err)
			}
			db, recorded := d.PlatformRecording(t, platform.RoleApp)
			explain := d.Explainer(t, tn.ID, PlanLimit)
			var worst float64
			fn(t, d, tn, func(name string, read bool, queue func(p *runtime.Pipeline)) {
				t.Helper()
				run := db.Write
				if read {
					run = db.Read
				}
				if err := run(context.Background(), tn.ID, func(p *runtime.Pipeline) error {
					queue(p)
					return nil
				}); err != nil && !errors.Is(err, Rehearsal) {
					t.Fatalf("%s: %v", name, err)
				}
				queries := recorded.Take()
				if len(queries) == 0 {
					t.Fatalf("%s sent no query", name)
				}
				for _, q := range queries {
					plan := explain(q)
					worst = max(worst, plan.Work)
					if plan.Work > WorkPerRow*float64(rows) {
						start := strings.Join(strings.Fields(q.SQL)[:6], " ")
						t.Errorf("%s with the planner knowing %v: %s...\n\tdid %.0f units of "+
							"work for %d rows (%v)", name, k, start, plan.Work, rows, plan.Took)
					}
				}
			})
			t.Logf("worst statement: %.0f units of work for %d rows", worst, rows)
		})
	}
}

// WorkGrowsWithTheData holds every read of the cases to WorkPerRow units of work per row of the
// marketplace, in each state of the planner's knowledge (see EachKnowledge).
func WorkGrowsWithTheData(t *testing.T, rowsQuery string,
	cases func(tb testing.TB, d *DB, tn seed.Tenant) map[string]ReadCase) {
	t.Helper()
	EachKnowledge(t, rowsQuery, func(t *testing.T, d *DB, tn seed.Tenant,
		run func(string, bool, func(*runtime.Pipeline))) {
		for name, read := range cases(t, d, tn) {
			run(name, true, func(p *runtime.Pipeline) {
				if err := read(p); err != nil {
					t.Errorf("%s: %v", name, err)
				}
			})
		}
	})
}

// Statement is a query as a pool sent it.
type Statement struct {
	SQL  string
	Args []any
}

// Recorder keeps the queries (SELECT, WITH) that a pool sends.
type Recorder struct {
	mu   sync.Mutex
	sent []Statement
}

// Take returns the queries sent since the last call, in order.
func (r *Recorder) Take() []Statement {
	r.mu.Lock()
	defer r.mu.Unlock()
	sent := r.sent
	r.sent = nil
	return sent
}

// TraceQueryStart implements pgx.QueryTracer.
func (r *Recorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn,
	q pgx.TraceQueryStartData) context.Context {
	if isQuery(q.SQL) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.sent = append(r.sent, Statement{q.SQL, q.Args})
	}
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (*Recorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func isQuery(sql string) bool {
	for strings.HasPrefix(sql, "--") {
		_, sql, _ = strings.Cut(sql, "\n")
	}
	word := strings.Fields(sql)
	return len(word) > 0 && (word[0] == "SELECT" || word[0] == "WITH")
}

// PlatformRecording is PlatformSequential on a pool that records the queries it sends. It does not
// prepare statements, so that every query is recorded with its text, and it runs them without
// nested loops: what is recorded must not depend on the plan it is to be judged by.
func (d *DB) PlatformRecording(tb testing.TB, role string) (*platform.DB, *Recorder) {
	tb.Helper()
	r := new(Recorder)
	db := d.open(tb, role, false, func(cfg *pgx.ConnConfig) {
		cfg.Tracer = r
		cfg.RuntimeParams["enable_nestloop"] = "off"
	})
	p := platform.New(db, runtime.WithPrepared(false))
	tb.Cleanup(func() { p.Close() })
	return p, r
}

// Plan is how the server executed a query.
type Plan struct {
	// Work counts, over the whole run, what every node of the plan was asked for and produced or
	// discarded: a plan that runs a part again for every row of another has the product of the two.
	Work float64
	Took time.Duration
}

// Explainer returns a function that runs a query as the application does for the tenant, in a
// read-only transaction of its own under EXPLAIN ANALYZE, and reports what the server did. A
// query that takes longer than limit is cancelled, and its plan has infinite Work.
func (d *DB) Explainer(tb testing.TB, tenant platform.TenantID, limit time.Duration) func(
	Statement) Plan {
	tb.Helper()
	db := d.Open(tb, platform.RoleApp, false)
	return func(q Statement) Plan {
		tb.Helper()
		out, err := explain(db, tenant, limit, q)
		if platform.SQLState(err) == "57014" { // query_canceled: statement_timeout
			return Plan{Work: math.Inf(1), Took: limit}
		}
		if err != nil {
			tb.Fatalf("testpg: explaining %s %v: %v", q.SQL, q.Args, err)
		}
		plan, err := parsePlan(out)
		if err != nil {
			tb.Fatalf("testpg: %v: %s", err, out)
		}
		return plan
	}
}

func explain(db *sql.DB, tenant platform.TenantID, limit time.Duration,
	q Statement) (string, error) {
	// not read-only: a lock statement (SELECT ... FOR NO KEY UPDATE) is explained too, and what
	// EXPLAIN ANALYZE ran, locks and writes, is rolled back
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	for _, set := range []struct{ name, value string }{
		{"app.tenant_id", strconv.FormatInt(int64(tenant), 10)},
		{"statement_timeout", strconv.FormatInt(limit.Milliseconds(), 10)},
	} {
		if _, err := tx.Exec(`SELECT set_config($1, $2, true)`, set.name, set.value); err != nil {
			return "", err
		}
	}
	var out string
	err = tx.QueryRow("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) "+q.SQL, q.Args...).Scan(&out)
	return out, err
}

type planNode struct {
	Rows           float64    `json:"Actual Rows"`
	Loops          float64    `json:"Actual Loops"`
	Filtered       float64    `json:"Rows Removed by Filter"`
	JoinFiltered   float64    `json:"Rows Removed by Join Filter"`
	RecheckRemoved float64    `json:"Rows Removed by Index Recheck"`
	Plans          []planNode `json:"Plans"`
}

func (n planNode) work() float64 {
	w := n.Loops * (1 + n.Rows + n.Filtered + n.JoinFiltered + n.RecheckRemoved)
	for _, c := range n.Plans {
		w += c.work()
	}
	return w
}

func parsePlan(explained string) (Plan, error) {
	var out []struct {
		Plan      *planNode `json:"Plan"`
		Execution float64   `json:"Execution Time"`
	}
	if err := json.Unmarshal([]byte(explained), &out); err != nil {
		return Plan{}, err
	}
	if len(out) != 1 || out[0].Plan == nil || out[0].Plan.Loops == 0 {
		return Plan{}, fmt.Errorf("not the plan of an executed query")
	}
	took := time.Duration(out[0].Execution * float64(time.Millisecond))
	return Plan{out[0].Plan.work(), took}, nil
}
