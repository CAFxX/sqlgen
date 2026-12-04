package integration

// The fixtures of the wire-vs-sequential matrices (compareWireSeq): pools kept across the subtests, a fixture
// reset in one round-trip, and on CockroachDB several isolated copies so that subtests can overlap.

import (
	"database/sql"
	"strings"
	"sync"
	"testing"
)

// wireFixture is one copy of sg_items: the pool that resets and reads it back and one pool per path under test.
type wireFixture struct{ admin, seq, wire *sql.DB }

const wireFixtureReset = "DELETE FROM sg_items; INSERT INTO sg_items VALUES " +
	"(1, 1, 'n1', 10, 'new'), (2, 1, 'n2', 20, 'new'), (3, 1, 'n3', 30, 'new'), (4, 1, 'n4', 40, 'new')"

// cockroachLanes is how many matrix subtests run at once on CockroachDB. It keeps the write locks of a
// transaction whose writes were all rolled back to a savepoint until the transaction's heartbeat expires
// (about 5.5 s), even though the following ROLLBACK succeeds at once. A single-round-trip pipeline with a
// failing guard inside a caller's transaction does exactly that, so the next read of the fixture waits, and the
// matrices spend most of their time in those waits. Fixtures of their own let the waits overlap.
const cockroachLanes = 16

// runWireMatrix runs compareWireSeq for every run mode x scenario as subtests of t, spread over lanes that
// each own a fixture: the testLanes databases of inLanes, or on CockroachDB schemas of one database.
func runWireMatrix(t *testing.T, e engine, scenarios []scenario) {
	t.Helper()
	type job struct {
		mode runMode
		sc   scenario
	}
	var all []job
	for _, mode := range runModes {
		for _, sc := range scenarios {
			all = append(all, job{mode, sc})
		}
	}
	run := func(t *testing.T, fx wireFixture, j job) {
		t.Run(strings.ReplaceAll(j.mode.name+"/"+j.sc.name, " ", "_"), func(t *testing.T) {
			compareWireSeq(t, fx, j.mode, j.sc)
		})
	}
	if e.family != famCockroach {
		inLanes(t, e, func(t *testing.T, e engine, db *sql.DB, lane int) {
			setupItems(t, db)
			fx := wireFixture{db, openWire(t, e.dsn, false), openWire(t, e.dsn, true)}
			for i := lane; i < len(all); i += testLanes {
				run(t, fx, all[i])
			}
		})
		return
	}
	e, db := fork(t, e)
	jobs := make(chan job)
	var wg sync.WaitGroup
	for _, fx := range schemaFixtures(t, db, e.dsn, min(cockroachLanes, len(all))) {
		wg.Go(func() { // t.Run may be called from several goroutines; each owns its fixture
			for j := range jobs {
				run(t, fx, j)
			}
		})
	}
	for _, j := range all {
		jobs <- j
	}
	close(jobs)
	wg.Wait()
}

// schemaFixtures creates n schemas holding an empty sg_items each (dropped when t ends), concurrently: schema
// changes are slow one at a time on CockroachDB.
func schemaFixtures(t *testing.T, db *sql.DB, dsn string, n int) []wireFixture {
	t.Helper()
	sep := " " // a keyword=value DSN
	if strings.Contains(dsn, "://") {
		sep = "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
	}
	fixtures := make([]wireFixture, n)
	names := make([]string, n)
	for i := range fixtures {
		names[i] = uniqueName("sg_lane")
		laneDSN := dsn + sep + "search_path=" + names[i]
		fixtures[i] = wireFixture{openWire(t, laneDSN, false), openWire(t, laneDSN, false), openWire(t, laneDSN, true)}
	}
	t.Cleanup(func() { // registered after the pools' cleanups, so runs before them
		if _, err := db.Exec("DROP SCHEMA IF EXISTS " + strings.Join(names, ", ") + " CASCADE"); err != nil {
			t.Errorf("drop the fixture schemas: %v", err)
		}
	})
	var wg sync.WaitGroup
	for i, fx := range fixtures {
		wg.Go(func() {
			for _, q := range []struct {
				db  *sql.DB
				sql string
			}{{db, "CREATE SCHEMA " + names[i]}, {fx.admin, itemsDDL}, {fx.admin, itemsIndexDDL}} {
				if _, err := q.db.Exec(q.sql); err != nil {
					t.Errorf("fixture %s: %s: %v", names[i], firstLine(q.sql), err)
					return
				}
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	return fixtures
}
