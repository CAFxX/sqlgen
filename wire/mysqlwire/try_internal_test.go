package mysqlwire

// Hermetic tests of Try blocks on a server that cannot prepare ROLLBACK TO SAVEPOINT (MySQL): the end of a block
// that is to be undone stops the batch, and the driver goes on with the rest of it (genrt.MySQLBatch.TryResume).

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
)

// tryDesc is a statement gated in its WHERE clause, as generated code renders every one.
var tryDesc = &genrt.QueryDescriptor{Name: "Upd", StmtID: 1, StmtVerb: genrt.VerbUpdate,
	Segments: []string{"UPDATE t SET v = 1", ""},
	Slots:    []genrt.Slot{{Kind: genrt.SlotBranchGuardWhere}}}

// batchMarkerRe matches the end of a block of a batch on MySQL, which builds its marker (genrt.MySQLBatch.TryResume).
var batchMarkerRe = regexp.MustCompile(`CONCAT\('(sg:[A-Za-z0-9_-]{11}:)',\d+\)`)

// markerOf returns what the markers of the batch q begin with: the marker prefix and the batch's nonce.
func markerOf(t *testing.T, q string) string {
	t.Helper()
	m := batchMarkerRe.FindStringSubmatch(q)
	if m == nil {
		t.Fatalf("no end of a block in %q", q)
	}
	return m[1]
}

// endOfBlock is the error with which the end of block n asks to be undone, in a batch whose markers begin with
// marker: the server quotes the marker, which the end's PREPARE parses.
func endOfBlock(marker, n string) error { return syntaxErrorNear(marker + n) }

// syntaxErrorNear is MySQL's error for a statement that is not SQL from fragment on.
func syntaxErrorNear(fragment string) error { return syntaxErrorIn(syntaxMessages[0].format, fragment) }

// syntaxErrorIn is the error 1064 of a server that words it as format does, quoting fragment as the text it could not
// parse.
func syntaxErrorIn(format, fragment string) error {
	return &mysql.MySQLError{Number: 1064, Message: fmt.Sprintf(format, fragment)}
}

// syntaxMessages are the messages of error 1064 in the languages a session can ask for (lc_messages), as the engines
// render them (the real-engine TestTryBlocksInEveryMessageLanguage runs them all): the quoted fragment is not the first
// text they quote, and anything may follow it.
var syntaxMessages = []struct{ name, format string }{
	{"en_US", "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version " +
		"for the right syntax to use near '%s' at line 1"},
	{"hu_HU", "A Szintaktikai hiba a '%s'-hez kozeli a 1 sorban"},
	{"ko_KR", "'SQL 구문에 오류가 있습니다.' 에러 같읍니다. ('%s' 명령어 라인 1)"},
	{"sr_RS", "'Imate grešku u vašoj SQL sintaksi' u iskazu '%s' na liniji 1"},
}

// summaryOf answers the summary SELECT at the end of q: each variable gets its value in vals, 0 if it has none.
func summaryOf(q string, vals map[string]int64) driver.Rows {
	stmts := strings.Split(strings.TrimSuffix(q, ";"), ";")
	cols := strings.Split(strings.TrimPrefix(stmts[len(stmts)-1], "SELECT "), ",")
	row := make([]driver.Value, len(cols))
	for i, c := range cols {
		row[i] = vals[c]
	}
	return rowsOf(fset{cols: cols, rows: [][]driver.Value{row}})
}

// tryRun runs, on a companion of a MySQL server that route answers, a PipelineTx of two blocks, each with an
// assertion, and a statement behind them; it returns the pipeline's error, the blocks', the companion's queries
// behind the probes, and the companion.
func tryRun(t *testing.T, ctx context.Context, route func(q string) (driver.Rows, error, bool)) (
	err error, blocks [2]error, batches []string, comp *validConn,
) {
	t.Helper()
	comp = &validConn{minConn: capableConn(), valid: true}
	comp.sp = func() (driver.Rows, error) { return nil, myErr(1295) } // MySQL
	comp.route = route
	multi := &seqConnector{conns: []driver.Conn{comp}}
	db := sql.OpenDB(fakeConnector{conn: &userConn{Conn: &minConn{}, c: &connector{loc: time.UTC, multi: multi}}})
	t.Cleanup(func() { _ = db.Close() })
	cache := genrt.NewStmtCache()
	t.Cleanup(func() { _ = cache.Close() })
	var tries [2]*genrt.Try[*genrt.Pipeline]
	same := func(p *genrt.Pipeline) *genrt.Pipeline { return p }
	queue := func(p *genrt.Pipeline) *genrt.ExecFuture {
		return p.QueueExec(1, tryDesc, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
	}
	err = genrt.RunPipelineTx(ctx, db, cache, nil, false, genrt.EngineMySQL, nil, nil, func(p *genrt.Pipeline) error {
		for i := range tries {
			tries[i] = genrt.QueueTry(p, func(p *genrt.Pipeline) { queue(p).AssertRows(1) }, same)
		}
		queue(p)
		return nil
	})
	for i, b := range tries {
		blocks[i] = b.Err()
	}
	for _, q := range comp.log() {
		if !strings.HasPrefix(q, "SELECT @@max_allowed_packet") && !strings.Contains(q, "sqlgen_probe") {
			batches = append(batches, q)
		}
	}
	return err, blocks, batches, comp
}

// The probe asks whether the server prepares ROLLBACK TO SAVEPOINT. Any error of the server, one that is no verdict
// elsewhere included, says it does not: the server has passed the other probes, and a batch that stops at the end of a
// block asks for nothing more, so one that fails this probe every time still runs pipelines. A transport error or the
// end of the probe's context is no verdict.
func TestProbeOfSavepoints(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name       string
		sp         func() (driver.Rows, error)
		savepoints bool
		state      capState
	}{
		{"prepared (MariaDB, TiDB)", func() (driver.Rows, error) { return rowsOf(fset{}), nil }, true, capYes},
		{"refused (MySQL)", func() (driver.Rows, error) { return nil, myErr(1295) }, false, capYes},
		{"refused when closed", func() (driver.Rows, error) {
			r := rowsOf(fset{})
			r.closeErr = myErr(1295)
			return r, nil
		}, false, capYes},
		{"another refusal (a proxy)", func() (driver.Rows, error) { return nil, myErr(1064) }, false, capYes},
		{"the catch-all of TiDB and Vitess", func() (driver.Rows, error) { return nil, myErr(1105) }, false, capYes},
		{"short of prepared statements (MariaDB's limit)", probeFails(myErr(1461)), false, capYes},
		{"short of memory", func() (driver.Rows, error) { return nil, myErr(1037) }, false, capYes},
		{"a killed query", func() (driver.Rows, error) { return nil, myErr(1317) }, false, capYes},
		{"transport error", func() (driver.Rows, error) { return nil, errTransport }, false, capUnknown},
		{"an unusable connection", func() (driver.Rows, error) { return nil, driver.ErrBadConn }, false, capUnknown},
		{"the probe ran out of time", func() (driver.Rows, error) { return nil, context.DeadlineExceeded }, false,
			capUnknown},
		{"transport error when closed", func() (driver.Rows, error) {
			r := rowsOf(fset{})
			r.closeErr = errTransport
			return r, nil
		}, false, capUnknown},
	} {
		conn, cn, mc := probeConn(func() (driver.Rows, error) { return goodProbe(), nil })
		mc.sp = c.sp
		err := conn.probe(context.Background(), cn, "8.4.0")
		_, _, _, _, savepoints := conn.capable()
		if (err != nil) != (c.state == capUnknown) || conn.state != c.state || savepoints != c.savepoints {
			t.Errorf("%s: err = %v, state %v, savepoints %v", c.name, err, conn.state, savepoints)
		}
	}
}

// Each block rolled back costs one more round trip, which sends the ROLLBACK TO SAVEPOINT and the rest of the
// batch; the outcomes are those of the sequential path, whatever the language of the server's messages.
func TestTryBlocksResumeBehindTheEndOfEachBlockUndone(t *testing.T) {
	t.Parallel()
	for _, lang := range syntaxMessages {
		t.Run(lang.name, func(t *testing.T) {
			t.Parallel()
			counts := map[string]int64{
				"@sqlgen_f": -1, "@sqlgen_n0": 0, "@sqlgen_n1": 0, "@sqlgen_n2": 1, "@sqlgen_t0": 0, "@sqlgen_t1": 1,
			}
			turn, marker := 0, ""
			err, blocks, batches, _ := tryRun(t, context.Background(), func(q string) (driver.Rows, error, bool) {
				if !strings.HasPrefix(q, "SET @sqlgen_p=-1;") && !strings.HasPrefix(q, "ROLLBACK TO SAVEPOINT") {
					return nil, nil, false
				}
				turn++
				if turn == 1 {
					marker = markerOf(t, q)
				}
				if turn <= 2 {
					return nil, syntaxErrorIn(lang.format, marker+string(rune('0'+turn-1))), true
				}
				return summaryOf(q, counts), nil, true
			})
			if err != nil || !errors.Is(blocks[0], sqlgen.ErrRolledBack) ||
				!errors.Is(blocks[1], sqlgen.ErrRolledBack) {
				t.Fatalf("err = %v, blocks %v", err, blocks)
			}
			if len(batches) != 3 {
				t.Fatalf("%d turns, want 3: %q", len(batches), batches)
			}
			for n, q := range batches[1:] {
				sp := "sqlgen_sp_t" + string(rune('0'+n)) + "b"
				at := strings.Index(batches[0], "RELEASE SAVEPOINT "+sp+";")
				if at < 0 || q != "ROLLBACK TO SAVEPOINT "+sp+";"+batches[0][at:] {
					t.Fatalf("turn %d = %q, want the rest of the batch from block %d's end", n+2, q, n)
				}
			}
		})
	}
}

// An error that is not the end of a block, in the first round trip or a later one, fails the pipeline as without
// blocks: the transaction is rolled back, and the prepared statement deallocated.
func TestTryBlocksFailOnAnyOtherError(t *testing.T) {
	t.Parallel()
	// An answer is given the batch's marker; in a quoted text, $m stands for it.
	type answer = func(marker string) error
	fixed := func(err error) answer { return func(string) error { return err } }
	in := func(lang int, text string) answer {
		return func(m string) error {
			return syntaxErrorIn(syntaxMessages[lang].format, strings.ReplaceAll(text, "$m", m))
		}
	}
	near := func(text string) answer { return in(0, text) }
	end := func(n string) answer { return near("$m" + n) }
	for _, c := range []struct {
		name  string
		turns []answer // what each round trip answers
	}{
		{"another error first", []answer{fixed(myErr(1062))}},
		{"another error behind the end of a block", []answer{end("0"), fixed(myErr(1062))}},
		{"the end of a block that does not exist", []answer{end("2")}},
		{"an earlier end behind a later one", []answer{end("1"), end("0")}},
		{"the same end twice", []answer{end("0"), end("0")}},
		{"a syntax error that is not an end", []answer{fixed(&mysql.MySQLError{Number: 1064, Message: "near 'x'"})}},
		// a statement that is not SQL whose text quotes the marker: only the whole fragment is an end
		{"a fragment that begins with an end", []answer{near("$m0 x")}},
		{"a fragment that ends with an end", []answer{near("x $m0")}},
		{"an end not quoted", []answer{func(m string) error {
			return &mysql.MySQLError{Number: 1064, Message: "near " + m + "0 at line 1"}
		}}},
		{"an end with a leading zero", []answer{near("$m00")}},
		{"an end without a number", []answer{near("$m")}},
		{"an end with a sign", []answer{near("$m+0")}},
		{"an end beyond any int", []answer{near("$m99999999999999999999")}},
		{"an end without the batch's nonce", []answer{near("sg:0")}},
		{"the end of another batch", []answer{near("sg:AAAAAAAAAAA:0")}},
		{"another error naming an end", []answer{func(m string) error {
			return &mysql.MySQLError{Number: 1146, Message: "Table '" + m + "0' doesn't exist"}
		}}},
		{"the same end twice, in another language", []answer{end("0"), in(2, "$m0")}},
		{"a syntax error that is not an end, in another language", []answer{in(3, "x")}},
		{"another, behind the end of a block", []answer{end("0"), in(1, "x")}},
		// A syntax error of a body's last statement quotes up to 80 characters of what follows: the end, which
		// builds the marker and so never holds it.
		{"a syntax error that quotes the end", []answer{
			near(");SET @sqlgen_p=-1;SET @sqlgen_q=IF(@sqlgen_t0>=0,CONCAT('$m',0),'DO 0');PREPARE"),
		}},
		{"behind the end of a block, a syntax error that quotes the next end", []answer{
			end("0"), in(2, ");SET @sqlgen_p=-1;SET @sqlgen_q=IF(@sqlgen_t1>=0,CONCAT('$m',1),'DO 0');PREPARE"),
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			turn, marker := 0, ""
			var recovery string
			var last error
			err, _, batches, _ := tryRun(t, context.Background(), func(q string) (driver.Rows, error, bool) {
				if strings.HasPrefix(q, "ROLLBACK;SELECT @sqlgen_p;") {
					recovery = q
					return rowsOf(one(int64(0))), nil, true
				}
				if !strings.HasPrefix(q, "SET @sqlgen_p=-1;") && !strings.HasPrefix(q, "ROLLBACK TO SAVEPOINT") {
					return nil, nil, false
				}
				turn++
				if turn == 1 {
					marker = markerOf(t, q)
				}
				last = c.turns[turn-1](marker)
				return nil, last, true
			})
			var me *mysql.MySQLError
			if !errors.As(err, &me) || me != last {
				t.Fatalf("err = %v, want %v", err, last)
			}
			if turn != len(c.turns) || recovery != "ROLLBACK;SELECT @sqlgen_p;DEALLOCATE PREPARE sqlgen_s;" ||
				len(batches) != turn+1 {
				t.Fatalf("%d turns, recovery %q, queries %q", turn, recovery, batches)
			}
		})
	}
}

// A batch that ends between its round trips (behind the end of a block to be undone) leaves no transaction open on
// the companion, which the next batch's START TRANSACTION would commit: it is rolled back, or the companion closed.
// Only a context that ended before the next round trip was sent says that nothing was committed; nothing is sent
// again.
func TestTryBlocksEndedBetweenTurns(t *testing.T) {
	t.Parallel()
	recovered := func() (driver.Rows, error) { return rowsOf(one(int64(2))), nil }
	for _, c := range []struct {
		name     string
		second   error                       // what the second round trip answers; nil: the context ends before it
		recovery func() (driver.Rows, error) // what the recovery answers
		unknown  bool                        // the outcome is unknown, not known to be uncommitted
		turns    int                         // round trips sent, the recovery included
		closed   bool                        // the companion is closed
	}{
		{"the context ends", nil, recovered, false, 2, false},
		{"the context ends, the rollback fails", nil, probeFails(errTransport), false, 2, true},
		{"the driver sees the context end before it sends", context.Canceled, recovered, true, 3, false},
		{"the connection is lost", errTransport, recovered, true, 2, true},
		{"the driver finds the connection gone", driver.ErrBadConn, recovered, true, 2, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			turn := 0
			err, _, batches, comp := tryRun(t, ctx, func(q string) (driver.Rows, error, bool) {
				switch {
				case strings.HasPrefix(q, "ROLLBACK;SELECT @sqlgen_p;"):
					r, err := c.recovery()
					return r, err, true
				case !strings.HasPrefix(q, "SET @sqlgen_p=-1;") && !strings.HasPrefix(q, "ROLLBACK TO SAVEPOINT"):
					return nil, nil, false
				}
				turn++
				if turn == 1 {
					if c.second == nil {
						cancel()
					}
					return nil, endOfBlock(markerOf(t, q), "0"), true
				}
				return nil, c.second, true
			})
			want := c.second
			if want == nil {
				want = context.Canceled
			}
			if !errors.Is(err, want) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) != c.unknown {
				t.Fatalf("err = %v, want %v, outcome unknown: %v", err, want, c.unknown)
			}
			if len(batches) != c.turns || comp.closed != c.closed {
				t.Fatalf("queries %q, companion closed: %v", batches, comp.closed)
			}
			const recovery = "ROLLBACK;SELECT @sqlgen_p;"
			if c.turns > 2 && !strings.HasPrefix(batches[2], recovery) ||
				c.second == nil && !strings.HasPrefix(batches[1], recovery) {
				t.Fatalf("no rollback: %q", batches)
			}
		})
	}
}

// A context that has ended before the first round trip leaves nothing to undo: the batch sends nothing, the
// companion is not asked to roll back, and the failure says that nothing was committed.
func TestTryBlocksContextEndedBeforeTheFirstTurn(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err, _, batches, comp := tryRun(t, ctx, func(q string) (driver.Rows, error, bool) {
		if strings.HasPrefix(q, "SELECT @@max_allowed_packet") {
			cancel() // the companion has just been opened: the batch is about to be sent
		}
		return nil, nil, false
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || len(batches) != 0 ||
		comp.closed {
		t.Fatalf("err = %v, queries %q, companion closed: %v", err, batches, comp.closed)
	}
}
