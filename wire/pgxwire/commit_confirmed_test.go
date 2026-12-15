package pgxwire_test

// What a failure around the COMMIT says about the transaction, against a scripted backend: a real server cannot
// be made to fail between its answer to COMMIT and ReadyForQuery on demand (it does when the backend is
// terminated there, or the connection lost). No database is needed.

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// commitFault is how the scripted backend fails at the end of a transaction.
type commitFault struct {
	answered bool   // CommandComplete for the COMMIT comes first: the transaction is committed
	severity string // of the ErrorResponse: "ERROR" (ReadyForQuery follows), "FATAL" (the backend ends), "" (none: the connection is lost), healthy
	code     string
}

type fakeBackend struct {
	fault commitFault
	tag   string // of the CommandComplete that answers the COMMIT; "": COMMIT
	// failing is the first word of the statement that fails, with SQLSTATE failingCode, ahead of the COMMIT ("":
	// none). The server then skips to the next Sync, and answers a COMMIT of the aborted transaction with ROLLBACK.
	failing, failingCode string
	cockroach            bool // announces itself as CockroachDB
	// blocks answers a savepoint statement outside a transaction block with an error, as PostgreSQL does.
	blocks bool
	// outside counts the statements of the extended protocol run outside a transaction block, but for those that
	// start or end one.
	outside   atomic.Int64
	commits   atomic.Int64 // COMMITs answered with the tag COMMIT that ended a transaction
	rollbacks atomic.Int64 // ROLLBACKs received
	syncs     atomic.Int64 // Syncs received
	queries   atomic.Int64 // simple-protocol queries received
}

// healthy is the severity of a commitFault under which nothing fails.
const healthy = "OK"

// serve runs one session of the backend, in the simple and in the extended protocol, until it ends.
func (f *fakeBackend) serve(c net.Conn) error {
	be := pgproto3.NewBackend(c, c)
	if _, err := be.ReceiveStartupMessage(); err != nil {
		return err
	}
	be.Send(&pgproto3.AuthenticationOk{})
	params := [][2]string{{"DateStyle", "ISO, MDY"}, {"server_version", "16.0"}, {"client_encoding", "UTF8"},
		{"standard_conforming_strings", "on"}}
	if f.cockroach {
		params = append(params, [2]string{"crdb_version", "CockroachDB CCL v25.2.0"})
	}
	for _, p := range params {
		be.Send(&pgproto3.ParameterStatus{Name: p[0], Value: p[1]})
	}
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := be.Flush(); err != nil {
		return err
	}
	var last string
	var faulted, skip bool // the COMMIT has come; an error was sent, everything up to Sync is skipped
	var inTx, aborted bool
	status := func() byte {
		switch {
		case !inTx:
			return 'I'
		case aborted:
			return 'E'
		}
		return 'T'
	}
	commit := func() {
		faulted, inTx = true, false
		if f.fault.answered {
			tag := cmp.Or(f.tag, "COMMIT")
			if tag == "COMMIT" {
				f.commits.Add(1)
			}
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
		}
	}
	// end fails the session as the fault says, at the point where ReadyForQuery is due.
	end := func() (alive bool, err error) {
		if f.fault.severity != "" && f.fault.severity != healthy {
			be.Send(&pgproto3.ErrorResponse{Severity: f.fault.severity, SeverityUnlocalized: f.fault.severity, Code: f.fault.code, Message: "scripted failure"})
		}
		if f.fault.severity != "ERROR" && f.fault.severity != healthy {
			return false, be.Flush()
		}
		be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		return true, be.Flush()
	}
	for {
		msg, err := be.Receive()
		if err != nil {
			return nil // the client left
		}
		switch m := msg.(type) {
		case *pgproto3.Query:
			f.queries.Add(1)
			word, _, _ := strings.Cut(strings.ToUpper(m.String), " ")
			if word == "COMMIT" {
				commit()
				faulted = false
				if alive, err := end(); !alive || err != nil {
					return err
				}
				continue
			}
			switch word {
			case "BEGIN":
				inTx = true
			case "ROLLBACK":
				f.rollbacks.Add(1)
				inTx, aborted = false, false
			}
			tag := word
			if word == "INSERT" {
				tag = "INSERT 0 1"
			}
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
			be.Send(&pgproto3.ReadyForQuery{TxStatus: status()})
			if err := be.Flush(); err != nil {
				return err
			}
		case *pgproto3.Parse:
			last = strings.ToUpper(m.Query)
			if !skip {
				be.Send(&pgproto3.ParseComplete{})
			}
		case *pgproto3.Bind:
			if !skip {
				be.Send(&pgproto3.BindComplete{})
			}
		case *pgproto3.Describe:
			if !skip {
				be.Send(&pgproto3.NoData{})
			}
		case *pgproto3.Execute:
			if skip {
				continue
			}
			word, _, _ := strings.Cut(last, " ")
			switch {
			case f.failing != "" && word == f.failing:
				be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: f.failingCode,
					Message: "scripted failure of " + word})
				skip, aborted = true, inTx
			case f.blocks && !inTx && (word == "SAVEPOINT" || word == "RELEASE" ||
				strings.HasPrefix(last, "ROLLBACK TO")):
				be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "25P01",
					Message: word + " can only be used in transaction blocks"})
				skip = true
			case word == "COMMIT" && (aborted || !inTx):
				if f.fault == (commitFault{}) {
					return nil // the connection is lost before the answer
				}
				// what PostgreSQL answers: a failed transaction is rolled back, and with none nothing happens
				tag := "COMMIT"
				if aborted {
					tag = "ROLLBACK"
				}
				be.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
				inTx, aborted = false, false
			case word == "COMMIT":
				commit()
				skip = !f.fault.answered // the failure takes the place of the answer
			default:
				switch {
				case word == "BEGIN":
					inTx = true
				case !inTx && word != "ROLLBACK":
					f.outside.Add(1)
				}
				if word == "INSERT" {
					word = "INSERT 0 1"
				}
				be.Send(&pgproto3.CommandComplete{CommandTag: []byte(word)})
			}
		case *pgproto3.Sync:
			f.syncs.Add(1)
			if !faulted {
				skip = false
				be.Send(&pgproto3.ReadyForQuery{TxStatus: status()})
				if err := be.Flush(); err != nil {
					return err
				}
				continue
			}
			faulted, skip = false, false
			if alive, err := end(); !alive || err != nil {
				return err
			}
		case *pgproto3.Terminate:
			return nil
		}
	}
}

// start listens for the backend and returns the configuration of a pool on it.
func (f *fakeBackend) start(t *testing.T) *pgx.ConnConfig {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var sessions sync.WaitGroup
	sessions.Add(1)
	go func() {
		defer sessions.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			sessions.Add(1)
			go func() {
				defer sessions.Done()
				defer func() { _ = c.Close() }()
				_ = c.SetDeadline(time.Now().Add(30 * time.Second))
				if err := f.serve(c); err != nil {
					t.Error(err)
				}
			}()
		}
	}()
	t.Cleanup(func() { // after the pool's
		_ = ln.Close()
		sessions.Wait()
	})
	cfg, err := pgx.ParseConfig("postgres://u@" + ln.Addr().String() + "/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol // of the sequential path; batches have their own
	return cfg
}

// pool starts the backend and returns a pool on it, through pgxwire or plain pgx, with a statement cache.
func (f *fakeBackend) pool(t *testing.T, wire bool) (*sql.DB, *genrt.StmtCache) {
	t.Helper()
	cfg := f.start(t)
	connector := stdlib.GetConnector(*cfg)
	if wire {
		connector = pgxwire.Connector(cfg)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	cache := genrt.NewStmtCache(sqlgen.WithPrepared(false))
	t.Cleanup(func() { _ = cache.Close() })
	return db, cache
}

var insertOne = &genrt.QueryDescriptor{Name: "Ins", StmtID: 1, StmtVerb: genrt.VerbInsert, StaticSQL: "INSERT INTO t VALUES (1)", Segments: []string{"INSERT INTO t VALUES (1)"}}

// commitLanes are the ways sqlgen commits a transaction of one insert: in a single round trip through the wire
// driver (wire), and statement by statement, where database/sql does not say whether the server answered the
// COMMIT: through pgx's stdlib driver, or through the wire driver (pgxwire), where the BEGIN rides with the batch.
var commitLanes = []struct {
	name          string
	wire, pgxwire bool
	// run runs the transaction on db, under retry where the entry point takes it, counting the attempts.
	run     func(ctx context.Context, db *sql.DB, cache *genrt.StmtCache, attempts *int) error
	retries bool
}{
	{"PipelineTx in one round trip", true, true, runPipelineTx, true},
	{"standalone pipeline in one round trip", true, true, func(ctx context.Context, db *sql.DB, cache *genrt.StmtCache, attempts *int) error {
		*attempts++
		p := genrt.NewPipeline(ctx, db, cache, nil, false, genrt.EnginePostgres)
		queueInsert(p)
		return p.Flush()
	}, false},
	{"sequential PipelineTx", false, false, runPipelineTx, true},
	{"sequential InTx", false, false, runInTx, true},
	{"InTx on the wire driver", false, true, runInTx, true},
}

func runInTx(ctx context.Context, db *sql.DB, cache *genrt.StmtCache, attempts *int) error {
	return genrt.RunTxWithRetry(ctx, db, nil, nil, nil, []sqlgen.TxOption{commitRetry},
		func(tc *genrt.TxStmtCache) error {
			*attempts++
			p := genrt.NewPipeline(ctx, db, cache, tc, false, genrt.EnginePostgres)
			queueInsert(p)
			return p.Flush()
		})
}

var commitRetry = sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: time.Microsecond})

func queueInsert(p *genrt.Pipeline) {
	p.QueueExec(1, insertOne, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
}

func runPipelineTx(ctx context.Context, db *sql.DB, cache *genrt.StmtCache, attempts *int) error {
	return genrt.RunPipelineTx(ctx, db, cache, nil, false, genrt.EnginePostgres, nil, []sqlgen.TxOption{commitRetry}, func(p *genrt.Pipeline) error {
		*attempts++
		queueInsert(p)
		return nil
	})
}

// failingValuer is an argument whose conversion fails with err.
type failingValuer struct{ err error }

func (v failingValuer) Value() (driver.Value, error) { return nil, v.err }

// An argument the single round trip cannot convert fails ahead of anything being sent, and the failure is the
// application's whatever it says: no policy runs the callback again, although drivers report a lost connection
// in the same words.
func TestArgumentConversionFailureIsNeverRetried(t *testing.T) {
	t.Parallel()
	cause := errors.New("invalid connection")
	queueBad := func(p *genrt.Pipeline) {
		p.QueueExec(1, insertOne, genrt.RenderInput{},
			genrt.MakeVariantKey(1, 0, 0, 0), nil, args(failingValuer{cause}), nil)
	}
	for name, run := range map[string]func(ctx context.Context,
		db *sql.DB, cache *genrt.StmtCache, attempts *int) error{
		"PipelineTx": func(ctx context.Context, db *sql.DB, cache *genrt.StmtCache, attempts *int) error {
			return genrt.RunPipelineTx(ctx, db, cache, nil, false, genrt.EnginePostgres, nil, []sqlgen.TxOption{commitRetry}, func(p *genrt.Pipeline) error {
				*attempts++
				queueBad(p)
				return nil
			})
		},
		"a run of an InTx": func(ctx context.Context, db *sql.DB, cache *genrt.StmtCache, attempts *int) error {
			return genrt.RunTxWithRetry(ctx, db, nil, nil, nil, []sqlgen.TxOption{commitRetry}, func(tc *genrt.TxStmtCache) error {
				*attempts++
				p := genrt.NewPipeline(ctx, db, cache, tc, false, genrt.EnginePostgres)
				queueBad(p)
				return p.Flush()
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			backend := &fakeBackend{fault: commitFault{answered: true, severity: healthy}}
			db, cache := backend.pool(t, true)
			attempts := 0
			err := run(ctxT(t), db, cache, &attempts)
			if attempts != 1 || !errors.Is(err, cause) || !errors.Is(err, sqlgen.ErrInvalidArgument) || backend.commits.Load() != 0 {
				t.Fatalf("%d attempts, %d commits, err = %v", attempts, backend.commits.Load(), err)
			}
		})
	}
}

// A failure behind the server's answer to COMMIT is one of a committed transaction, and one in place of that
// answer proves a rollback only by its code. Whatever the code, a transaction that may have committed never runs
// again.
func TestFailureAroundTheCommit(t *testing.T) {
	t.Parallel()
	codes := []struct {
		code                 string
		refuses, isTransient bool // in place of the answer to COMMIT: proves a rollback; one to retry
	}{
		{"40001", true, true}, {"40P01", true, true}, {"55P03", true, true}, {"23505", true, false},
		{"57P01", false, false}, {"57014", false, false}, {"08006", false, false}, {"XX000", false, false},
	}
	faults := []commitFault{{answered: true}, {answered: false}} // the connection is lost
	for _, c := range codes {
		for _, severity := range []string{"ERROR", "FATAL"} {
			faults = append(faults, commitFault{true, severity, c.code}, commitFault{false, severity, c.code})
		}
	}
	for _, lane := range commitLanes {
		for _, fault := range faults {
			refuses, transient := false, false
			for _, c := range codes {
				if c.code == fault.code {
					refuses, transient = c.refuses, c.isTransient
				}
			}
			// Statement by statement the answer to COMMIT is not seen, so a code that proves a rollback is
			// believed; a server sends none behind that answer.
			if !lane.wire && fault.answered && refuses {
				continue
			}
			name := lane.name + ", " + fault.severity + " " + fault.code + " in place of the answer"
			if fault.answered {
				name = lane.name + ", " + fault.severity + " " + fault.code + " behind the answer"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				backend := &fakeBackend{fault: fault}
				db, cache := backend.pool(t, lane.pgxwire)
				attempts := 0
				err := lane.run(ctxT(t), db, cache, &attempts)

				confirmed := lane.wire && fault.answered
				unknown := !confirmed && (fault.answered || !refuses)
				runs := 1
				if lane.retries && !fault.answered && transient {
					runs = 3
				}
				if err == nil || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) != confirmed || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) != unknown {
					t.Fatalf("err = %v: want committed %v, outcome unknown %v", err, confirmed, unknown)
				}
				if attempts != runs {
					t.Fatalf("%d attempts, want %d (%v)", attempts, runs, err)
				}
				if (confirmed || unknown) && (genrt.IsRetryableTxError(err, false) ||
					genrt.IsRetryableTxError(err, true)) {
					t.Fatalf("retryable: %v", err)
				}
				var committed int64
				if fault.answered {
					committed = 1
				}
				if n := backend.commits.Load(); n != committed {
					t.Fatalf("the server committed %d times, want %d", n, committed)
				}
				var pgErr *pgconn.PgError
				if fault.severity != "" && (!errors.As(err, &pgErr) || pgErr.Code != fault.code) {
					t.Fatalf("the cause is lost: %v", err)
				}
			})
		}
	}
}

// Only the tag COMMIT confirms a commit. PostgreSQL answers the COMMIT of a failed transaction with ROLLBACK and
// no error, which proves that nothing was committed whatever fails behind it; any other tag proves nothing.
func TestCommitAnsweredWithAnotherTag(t *testing.T) {
	t.Parallel()
	for _, lane := range commitLanes {
		for _, tag := range []string{"ROLLBACK", "SELECT 1"} {
			for _, behind := range []commitFault{{true, healthy, ""}, {true, "FATAL", "57P01"}, {answered: true}} {
				// Statement by statement pgx reads the answer itself: it knows ROLLBACK only, and not when the
				// connection fails behind it.
				if !lane.wire && (tag != "ROLLBACK" || behind.severity != healthy) {
					continue
				}
				t.Run(lane.name+", "+tag+", then "+cmp.Or(behind.severity, "nothing"), func(t *testing.T) {
					t.Parallel()
					backend := &fakeBackend{fault: behind, tag: tag}
					db, cache := backend.pool(t, lane.pgxwire)
					attempts := 0
					err := lane.run(ctxT(t), db, cache, &attempts)
					rolledBack := tag == "ROLLBACK"
					if err == nil || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) == rolledBack ||
						errors.Is(err, pgx.ErrTxCommitRollback) != rolledBack {
						t.Fatalf("err = %v", err)
					}
					if attempts != 1 || backend.commits.Load() != 0 {
						t.Fatalf("%d attempts, %d commits (%v)", attempts, backend.commits.Load(), err)
					}
				})
			}
		}
	}
}

// A statement that fails ahead of the COMMIT ends the transaction in the batch's own round trip: the COMMIT, in a
// segment of its own behind a Sync, rolls the aborted transaction back, and no ROLLBACK follows. The error is the
// statement's, and a COMMIT that answers behind a BEGIN that failed confirms nothing. CockroachDB keeps the single
// Sync, behind which it can run the whole batch again by itself, and pays a ROLLBACK when a statement fails. A
// connection lost before the COMMIT of the aborted transaction answers changes nothing: the outcome is known.
func TestFailureAheadOfTheCommit(t *testing.T) {
	t.Parallel()
	type failure struct {
		statement, code string
		lost            bool // the connection is lost at the COMMIT
	}
	failures := []failure{{"", "", false}, {"BEGIN", "23505", false}, {"BEGIN", "40001", false},
		{"INSERT", "23505", false}, {"INSERT", "40001", false}, {"BEGIN", "23505", true}, {"INSERT", "40001", true}}
	for _, lane := range commitLanes {
		for _, cockroach := range []bool{false, true} {
			if !lane.wire {
				break
			}
			for _, f := range failures {
				name := fmt.Sprintf("%s, cockroach %v, %q fails with %q, lost %v",
					lane.name, cockroach, f.statement, f.code, f.lost)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					fault := commitFault{answered: true, severity: healthy}
					if f.lost {
						fault = commitFault{}
					}
					backend := &fakeBackend{fault: fault, failing: f.statement, failingCode: f.code,
						cockroach: cockroach}
					db, cache := backend.pool(t, true)
					attempts := 0
					err := lane.run(ctxT(t), db, cache, &attempts)

					runs, syncs, rollbacks, commits := 1, int64(2), int64(0), int64(0)
					if lane.retries && f.code == "40001" {
						runs = 3 // commitRetry
					}
					if cockroach || f.lost { // one Sync, or the second never arrives
						syncs = 1
					}
					if cockroach && f.statement == "INSERT" {
						rollbacks = 1
					}
					var pgErr *pgconn.PgError
					switch {
					case f.statement == "":
						commits = 1
						if err != nil {
							t.Fatal(err)
						}
					case !errors.As(err, &pgErr) || pgErr.Code != f.code,
						errors.Is(err, sqlgen.ErrCommittedResultUnreadable),
						errors.Is(err, sqlgen.ErrCommitOutcomeUnknown):
						t.Fatalf("err = %v, want the failure of %s", err, f.statement)
					}
					if attempts != runs {
						t.Fatalf("%d attempts, want %d (%v)", attempts, runs, err)
					}
					got := [3]int64{backend.syncs.Load(), backend.rollbacks.Load(), backend.commits.Load()}
					if want := [3]int64{syncs * int64(runs), rollbacks * int64(runs), commits}; got != want {
						t.Fatalf("Syncs, ROLLBACKs, commits = %v, want %v", got, want)
					}
				})
			}
		}
	}
}

// A transaction of the batch's own on a connection already in a transaction is refused before anything is sent:
// its COMMIT could end the transaction around it.
func TestTxPipelineRefusesAConnectionInATransaction(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{fault: commitFault{answered: true, severity: healthy}}
	db, _ := backend.pool(t, true)
	ctx := ctxT(t)
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	err = c.Raw(func(dc any) error {
		ops := []genrt.PipelineOp{{SQL: insertOne.StaticSQL, Decorators: genrt.OpDecorators{AssertRows: -1}}}
		return dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, ops)
	})
	if syncs, commits := backend.syncs.Load(), backend.commits.Load(); err == nil ||
		!strings.Contains(err.Error(), "in a transaction") || syncs != 0 || commits != 0 {
		t.Fatalf("err = %v, %d Syncs, %d commits", err, syncs, commits)
	}
}
