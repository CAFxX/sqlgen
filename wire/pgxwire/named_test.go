package pgxwire

// The named statements of a connection (named.go) against a server, randomized: batches of hot and cold
// statements over a few texts (one of which fails at its Parse), cut into segments at random, under a random
// bound, with names that collide or not, and with the server dropping what it holds (DEALLOCATE ALL) or finding a
// held plan stale (0A000) between batches. After every batch: no statement ran another statement's text, the
// server never held more statements than the bound, everything the connection believes confirmed is held with
// that very text, everything held is known to the connection, a stale error happens at most once per injected
// fault, and after a batch without failures the server holds exactly what the connection confirmed.
//
// The server is a stand-in (fakeStmtServer, always) or a real engine (the first one configured).

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/stdlib"
)

// fakeStmtServer is a stand-in for the part of a PostgreSQL session the named statements rely on: the extended
// protocol with named statements, Close, an error skipping to the next Sync, 26000 for a name it does not hold
// and 0A000 for one whose plan went stale. A statement's single row is the text it ran; a text that contains FAIL
// fails at its Parse.
type fakeStmtServer struct {
	mu       sync.Mutex
	held     map[string]string // name -> text
	stale    map[string]bool   // held names whose Bind fails with 0A000
	broken   map[string]bool   // texts whose Parse fails with 42P01, as after a DROP TABLE; "BREAK <text>" breaks one
	unclosed map[string]bool   // names whose Close fails
	limit    int               // the most names the session may hold
	params   [][2]string       // the ParameterStatus it sends at startup beyond PostgreSQL's
	problems []string          // what the client did wrong, as the server saw it
	ln       net.Listener
}

func startFakeStmtServer(t testing.TB, limit int, params ...[2]string) *fakeStmtServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeStmtServer{held: map[string]string{}, stale: map[string]bool{}, broken: map[string]bool{},
		unclosed: map[string]bool{}, limit: limit, params: params, ln: ln}
	done := make(chan struct{})
	go func() {
		defer close(done)
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer nc.Close()
		s.serve(nc)
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	return s
}

func (s *fakeStmtServer) serve(nc net.Conn) {
	be := pgproto3.NewBackend(nc, nc)
	if _, err := be.ReceiveStartupMessage(); err != nil {
		return
	}
	be.Send(&pgproto3.AuthenticationOk{})
	for _, p := range append([][2]string{{"server_version", "16.0"}, {"client_encoding", "UTF8"},
		{"standard_conforming_strings", "on"}, {"DateStyle", "ISO, MDY"}}, s.params...) {
		be.Send(&pgproto3.ParameterStatus{Name: p[0], Value: p[1]})
	}
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if be.Flush() != nil {
		return
	}
	var (
		skip            bool // an error was sent: everything up to the Sync is skipped
		unnamed, portal string
	)
	fail := func(code, msg string) {
		be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: code, Message: msg})
		skip = true
	}
	column := &pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
		{Name: []byte("t"), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1}}}
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		s.mu.Lock()
		switch msg.(type) {
		case *pgproto3.Sync:
			skip = false
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if be.Flush() != nil {
				s.mu.Unlock()
				return
			}
		case *pgproto3.Terminate:
			s.mu.Unlock()
			return
		}
		if skip {
			s.mu.Unlock()
			continue
		}
		switch m := msg.(type) {
		case *pgproto3.Parse:
			switch _, held := s.held[m.Name]; {
			case strings.Contains(m.Query, "FAIL"):
				fail("42601", "syntax error")
			case s.broken[m.Query]:
				fail("42P01", "relation does not exist")
			case m.Name == "":
				unnamed = m.Query
				be.Send(&pgproto3.ParseComplete{})
			case held:
				s.problems = append(s.problems, "Parse of a name held already: "+m.Name)
				fail("42P05", "prepared statement already exists")
			default:
				s.held[m.Name] = m.Query
				if len(s.held) > s.limit {
					problem := fmt.Sprintf("%d statements held, the bound is %d", len(s.held), s.limit)
					s.problems = append(s.problems, problem)
				}
				be.Send(&pgproto3.ParseComplete{})
			}
		case *pgproto3.Describe:
			if m.ObjectType == 'S' {
				be.Send(&pgproto3.ParameterDescription{})
			}
			be.Send(column)
		case *pgproto3.Close:
			if s.unclosed[m.Name] {
				fail("XX000", "scripted failure of a Close")
				break
			}
			delete(s.held, m.Name)
			delete(s.stale, m.Name)
			be.Send(&pgproto3.CloseComplete{})
		case *pgproto3.Bind:
			text, held := unnamed, true
			if m.PreparedStatement != "" {
				text, held = s.held[m.PreparedStatement]
			}
			switch {
			case !held:
				fail("26000", "prepared statement does not exist")
			case s.stale[m.PreparedStatement]:
				fail("0A000", "cached plan must not change result type")
			default:
				portal = text
				be.Send(&pgproto3.BindComplete{})
			}
		case *pgproto3.Execute:
			if text, ok := strings.CutPrefix(portal, "BREAK "); ok {
				s.broken[text] = true
			}
			be.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(portal)}})
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		}
		s.mu.Unlock()
	}
}

// stmtModelEnv is the server a run of the model test talks to.
type stmtModelEnv struct {
	c *conn
	// texts are the statements (the last one fails at its Parse), and want the row each one answers.
	texts, want []string
	// held returns what the session holds, name -> text.
	held func() map[string]string
	// deallocateAll drops every statement the session holds; markStale makes a held one stale, and breakText the
	// Parse of a text fail or no longer fail (false: it cannot).
	deallocateAll func()
	markStale     func(name string) bool
	breakText     func(text string, broken bool) bool
	problems      func() []string
}

func connectTo(t testing.TB, ctx context.Context, cfg *pgx.ConnConfig) *conn {
	t.Helper()
	dc, err := (&connector{base: stdlib.GetConnector(*cfg), names: &typeNames{}}).Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dc.Close() })
	c := dc.(*conn)
	// The bookkeeping is the same against every server: CockroachDB's, which Connect leaves unnamed, is checked too.
	c.named.unnamed = false
	return c
}

func fakeModelEnv(t *testing.T, ctx context.Context, limit int) *stmtModelEnv {
	s := startFakeStmtServer(t, limit)
	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://sqlgen@%s/sqlgen?sslmode=disable", s.ln.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	env := &stmtModelEnv{c: connectTo(t, ctx, cfg)}
	for i := range 6 {
		env.texts = append(env.texts, "SELECT "+strings.Repeat("x", i))
	}
	env.texts = append(env.texts, "SELECT FAIL")
	env.want = env.texts
	env.held = func() map[string]string { s.mu.Lock(); defer s.mu.Unlock(); return maps.Clone(s.held) }
	env.deallocateAll = func() { s.mu.Lock(); defer s.mu.Unlock(); clear(s.held); clear(s.stale) }
	env.markStale = func(name string) bool { s.mu.Lock(); defer s.mu.Unlock(); s.stale[name] = true; return true }
	env.breakText = func(text string, broken bool) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.broken[text] = broken
		return true
	}
	env.problems = func() []string { s.mu.Lock(); defer s.mu.Unlock(); return slices.Clone(s.problems) }
	return env
}

// engineModelEnv runs the model test on the first engine configured: the session's own pg_prepared_statements
// is what it holds, read and changed through the simple protocol, which prepares nothing.
func engineModelEnv(t *testing.T, ctx context.Context) *stmtModelEnv {
	cfg, err := pgx.ParseConfig(firstDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	env := &stmtModelEnv{c: connectTo(t, ctx, cfg)}
	pg := env.c.Conn.Conn().PgConn()
	for i := range 6 {
		label := "q" + strings.Repeat("x", i)
		env.texts, env.want = append(env.texts, "SELECT '"+label+"'::text"), append(env.want, label)
	}
	env.texts, env.want = append(env.texts, "SELECT 1 FROM sqlgen_no_such_table_FAIL"), append(env.want, "")
	exec := func(sql string) []*pgconn.Result {
		res, err := pg.Exec(ctx, sql).ReadAll()
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return res
	}
	env.held = func() map[string]string {
		held := map[string]string{}
		const list = `SELECT name, statement FROM pg_prepared_statements WHERE name LIKE 'sqlgen\_%'`
		for _, r := range exec(list)[0].Rows {
			held[string(r[0])] = serverText(string(r[1]))
		}
		return held
	}
	env.deallocateAll = func() { exec("DEALLOCATE ALL") }
	env.markStale = func(string) bool { return false }
	env.breakText = func(string, bool) bool { return false }
	env.problems = func() []string { return nil }
	return env
}

// serverText is the text of a statement as pg_prepared_statements shows it: CockroachDB shows the statement that
// would have prepared it, "PREPARE name (types) AS text".
func serverText(statement string) string {
	if !strings.HasPrefix(statement, "PREPARE ") {
		return statement
	}
	_, text, _ := strings.Cut(statement, " AS ")
	return text
}

// collidingName names every text by its length modulo 3: most texts share a name with another.
func collidingName(text string) string { return "sqlgen_c" + strconv.Itoa(len(text)%3) }

func TestNamedStatementsModel(t *testing.T) {
	t.Parallel()
	type run struct {
		name  string
		env   func(t *testing.T, ctx context.Context, limit int) *stmtModelEnv
		seeds int
		steps int
	}
	runs := []run{
		{"stand-in", fakeModelEnv, 24, 150},
		{"engine", func(t *testing.T, ctx context.Context, _ int) *stmtModelEnv {
			return engineModelEnv(t, ctx)
		}, 4, 60},
	}
	for _, rn := range runs {
		for seed := range rn.seeds {
			t.Run(fmt.Sprintf("%s/seed=%d", rn.name, seed), func(t *testing.T) {
				t.Parallel()
				r := rand.New(rand.NewPCG(uint64(seed), 0x5eed))
				limit := 1 + r.IntN(4)
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				env := rn.env(t, ctx, limit)
				if r.IntN(2) == 0 {
					env.c.named.nameOf = collidingName
				}
				checkStmtModel(t, ctx, env, r, limit, rn.steps)
			})
		}
	}
}

func checkStmtModel(t *testing.T, ctx context.Context, env *stmtModelEnv, r *rand.Rand, limit, steps int) {
	t.Helper()
	c, pg := env.c, env.c.Conn.Conn().PgConn()
	s := c.named
	// marked are the names the server was told to find stale.
	marked := map[string]bool{}
	// phantoms are the names the connection confirmed before the server dropped them behind its back: it cannot
	// know until it uses one of them, or parses it again.
	phantoms := map[string]bool{}
	broken := make([]bool, len(env.texts)) // the texts whose Parse fails for now
	for step := range steps {
		switch r.IntN(12) {
		case 0:
			env.deallocateAll()
			for name, e := range s.byName {
				phantoms[name] = phantoms[name] || e.confirmed
			}
			continue
		case 1:
			held := slices.Sorted(maps.Keys(env.held()))
			if len(held) > 0 {
				name := held[r.IntN(len(held))]
				marked[name] = env.markStale(name)
			}
			continue
		case 2:
			k := r.IntN(len(env.texts) - 1)
			if env.breakText(env.texts[k], !broken[k]) {
				broken[k] = !broken[k]
			}
			continue
		}
		s.begin()
		b := batchBuilder{named: s, tries: true} // tries: every segment is read, whatever failed before it
		var refs []stmtRef
		var want []int // per statement, the text it runs (-1: a Sync)
		for range 1 + r.IntN(8) {
			if r.IntN(5) == 0 {
				b.sync()
				refs, want = append(refs, stmtRef{role: roleSync}), append(want, -1)
				continue
			}
			k := r.IntN(len(env.texts))
			prepare := limit
			if r.IntN(5) == 0 {
				prepare = 0
			}
			b.execOp(env.texts[k], nil, nil, prepare)
			refs, want = append(refs, stmtRef{role: roleOp}), append(want, k)
		}
		b.sync()
		refs, want = append(refs, stmtRef{role: roleSync}), append(want, -1)
		results, _, err := b.send(ctx, pg, refs, nil)
		if err != nil && !errors.As(err, new(*pgconn.PgError)) {
			t.Fatalf("step %d: %v", step, err)
		}
		failedAny, stale := false, false
		for i, res := range results {
			if want[i] < 0 || res == skipped {
				continue
			}
			if res.Err != nil {
				failedAny = true
				switch {
				case want[i] == len(env.texts)-1: // the text that fails at its Parse
				case broken[want[i]] && (b.stmts[i].name == "" || b.stmts[i].parse): // a Parse that fails for now
				case staleNamed(res.Err) && (phantoms[b.stmts[i].name] || marked[b.stmts[i].name]):
					// the fault was injected: the connection could not know, and must forget
					stale = true
				default:
					t.Fatalf("step %d: statement %d (%q, name %q): %v",
						step, i, env.texts[want[i]], b.stmts[i].name, res.Err)
				}
				continue
			}
			if want[i] == len(env.texts)-1 {
				t.Fatalf("step %d: the failing text ran", step)
			}
			if len(res.Rows) != 1 || string(res.Rows[0][0]) != env.want[want[i]] {
				t.Fatalf("step %d: statement %d ran as %q (name %q), want %q",
					step, i, res.Rows, b.stmts[i].name, env.want[want[i]])
			}
		}
		if stale && len(s.byName) > 0 {
			t.Fatalf("step %d: the connection keeps %d statements after a stale error", step, len(s.byName))
		}
		held := env.held()
		if len(held) > limit {
			t.Fatalf("step %d: the session holds %d statements, the bound is %d", step, len(held), limit)
		}
		for name, e := range s.byName {
			if e.batch == s.batch && e.parseSeg >= 0 && e.confirmed {
				delete(phantoms, name) // parsed again
			}
		}
		if len(s.byName) == 0 {
			clear(phantoms)
			clear(marked)
		}
		confirmed := map[string]string{}
		for name, e := range s.byName {
			if e.confirmed && !phantoms[name] {
				confirmed[name] = e.text
				if held[name] != e.text {
					t.Fatalf("step %d: %s confirmed as %q, the server holds %q", step, name, e.text, held[name])
				}
			}
		}
		for name := range held {
			if s.byName[name] == nil && !slices.Contains(s.closing, name) {
				t.Fatalf("step %d: the server holds %s, unknown to the connection", step, name)
			}
			if e := s.byName[name]; e != nil && !e.confirmed {
				confirmed[name] = held[name] // taken over by a colliding text whose Parse an error skipped
			}
		}
		if failedAny {
			continue
		}
		if !maps.Equal(held, confirmed) || len(s.closing) != 0 {
			t.Fatalf("step %d: the server holds %v, the connection confirmed %v, closing %v",
				step, held, confirmed, s.closing)
		}
		for i := range b.stmts {
			name := b.stmts[i].name
			if e := s.byName[name]; name != "" && (e == nil || !e.confirmed || e.text != b.stmts[i].sql) {
				t.Fatalf("step %d: statement %d ran as %s, which the connection does not hold confirmed", step, i, name)
			}
		}
	}
	if p := env.problems(); len(p) > 0 {
		t.Fatalf("the server saw: %v", p)
	}
}

// A name is the first 128 bits of the SHA-256 of the exact text: the same in every process and every version, so
// that the statements of one text are shared by every cache on a connection, and within NAMEDATALEN (63).
func TestStmtName(t *testing.T) {
	t.Parallel()
	if got := stmtName("SELECT 1"); got != "sqlgen_e004ebd5b5532a4b85984a62f8ad48a8" {
		t.Fatalf("stmtName = %q", got)
	}
	if stmtName("SELECT 1 ") == stmtName("SELECT 1") || len(stmtName(strings.Repeat("x", 1<<16))) > 63 {
		t.Fatal("names")
	}
}

// sendTexts sends a batch of texts on c, each prepared under the hint prepare; an empty text ends a segment.
func sendTexts(ctx context.Context, c *conn, prepare int, texts ...string) (*batchBuilder, []*pgconn.Result, error) {
	c.named.begin()
	b := &batchBuilder{named: c.named, tries: true}
	var refs []stmtRef
	for _, text := range append(texts, "") {
		if text == "" {
			b.sync()
			refs = append(refs, stmtRef{role: roleSync})
			continue
		}
		b.execOp(text, nil, nil, prepare)
		refs = append(refs, stmtRef{role: roleOp})
	}
	results, _, err := b.send(ctx, c.Conn.Conn().PgConn(), refs, nil)
	return b, results, err
}

func fakeConn(t *testing.T, ctx context.Context, limit int) (*fakeStmtServer, *conn) {
	t.Helper()
	s := startFakeStmtServer(t, limit)
	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://sqlgen@%s/sqlgen?sslmode=disable", s.ln.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	return s, connectTo(t, ctx, cfg)
}

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// On a real server: a statement prepared ahead of a failure of its batch stays prepared even when the transaction
// is rolled back, one queued behind the failure is never created, and a segment behind the failure prepares again
// what an earlier one was to prepare.
func TestNamedFailuresOnAnEngine(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	env := engineModelEnv(t, ctx)
	c, pg := env.c, env.c.Conn.Conn().PgConn()
	exec := func(sql string) {
		if _, err := pg.Exec(ctx, sql).ReadAll(); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	a, b, d, fail := env.texts[0], env.texts[1], env.texts[2], env.texts[len(env.texts)-1]
	exec("BEGIN")
	_, results, err := sendTexts(ctx, c, 4, a, fail, b)
	if pgCode(err) != "42P01" || results[0].Err != nil || results[2] != skipped {
		t.Fatalf("err %v, results %v", err, results)
	}
	exec("ROLLBACK")
	if held := env.held(); !maps.Equal(held, map[string]string{stmtName(a): a}) {
		t.Fatalf("after the ROLLBACK the server holds %v", held)
	}
	if e := c.named.byText[b]; e == nil || e.confirmed {
		t.Fatalf("the statement behind the failure is %+v", e)
	}
	sent, results, err := sendTexts(ctx, c, 4, fail, d, "", d)
	if pgCode(err) != "42P01" || results[1] != skipped || !sent.stmts[3].parse || results[3].Err != nil ||
		string(results[3].Rows[0][0]) != env.want[2] {
		t.Fatalf("err %v, results %v", err, results)
	}
	if held := env.held(); !maps.Equal(held, map[string]string{stmtName(a): a, stmtName(d): d}) {
		t.Fatalf("the server holds %v", held)
	}
}

// A statement parsed again in a later segment, whose Parse then fails (the batch dropped what it reads in
// between), is no longer held: its Close went through. It is parsed again on its next use.
func TestNamedFailedParseAfterACloseIsNotConfirmed(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, c := fakeConn(t, ctx, 4)
	const a = "SELECT a"
	b, results, err := sendTexts(ctx, c, 4, a, "BREAK "+a, "", a)
	if pgCode(err) != "42P01" || pgCode(results[3].Err) != "42P01" || !b.stmts[3].parse {
		t.Fatalf("err %v, results %v", err, results)
	}
	if e := c.named.byText[a]; e == nil || e.confirmed {
		t.Fatalf("the statement whose Parse failed is %+v", e)
	}
	s.mu.Lock()
	clear(s.broken)
	_, held := s.held[c.named.nameOf(a)]
	s.mu.Unlock()
	if held {
		t.Fatal("the server holds the statement after its Close")
	}
	b, results, err = sendTexts(ctx, c, 4, a)
	if err != nil || !b.stmts[0].parse || string(results[0].Rows[0][0]) != a {
		t.Fatalf("the next use: err %v, parse %v", err, b.stmts[0].parse)
	}
}

// A Close at the head of a batch that fails fails the batch ahead of its statements, and is sent again by the
// next one.
// A name whose Close failed and that the connection takes back before the Close is sent again is not closed:
// its own Close precedes its Parse.
func TestNamedClosingNameTakenBack(t *testing.T) {
	t.Parallel()
	s := newNamedStmts(false)
	s.begin()
	const a, b = "SELECT a", "SELECT b"
	s.closeFailed(s.nameOf(a), s.nameOf(b))
	if name, parse := s.plan(a, 4, 0); name != s.nameOf(a) || !parse {
		t.Fatalf("plan: %q %v", name, parse)
	}
	if got := s.takeClosing(); !slices.Equal(got, []string{s.nameOf(b)}) || s.closing != nil {
		t.Fatalf("closing %v, left %v", got, s.closing)
	}
}

// A connection prepares nothing on a server that announces itself as CockroachDB, and only there.
func TestConnectionToCockroachDBPreparesNothing(t *testing.T) {
	t.Parallel()
	for _, crdb := range []bool{false, true} {
		var params [][2]string
		if crdb {
			params = append(params, [2]string{"crdb_version", "CockroachDB CCL v25.2.0"})
		}
		s := startFakeStmtServer(t, 4, params...)
		cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://sqlgen@%s/sqlgen?sslmode=disable", s.ln.Addr()))
		if err != nil {
			t.Fatal(err)
		}
		dc, err := (&connector{base: stdlib.GetConnector(*cfg), names: &typeNames{}}).Connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = dc.Close() }) // ahead of the server's, which waits for the connection to end
		if c := dc.(*conn); c.named == nil || c.named.unnamed != crdb {
			t.Fatalf("CockroachDB %v: named statements %+v", crdb, c.named)
		}
	}
}

// A connection that prepares nothing (CockroachDB's) sends every statement unnamed, however hot, and holds nothing.
func TestUnnamedPreparesNothing(t *testing.T) {
	t.Parallel()
	s := newNamedStmts(true)
	for range 3 {
		s.begin()
		if name, parse := s.plan("SELECT a", 4, 0); name != "" || parse {
			t.Fatalf("plan: %q %v", name, parse)
		}
	}
	if len(s.byText) != 0 || len(s.byName) != 0 || s.takeClosing() != nil {
		t.Fatalf("holds %v %v", s.byText, s.byName)
	}
}

// Only the complaints about a statement the server no longer holds as the connection believes are stale.
func TestStaleNamed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Code: "26000", Message: "prepared statement does not exist"}, true},
		{&pgconn.PgError{Code: "0A000", Routine: "RevalidateCachedQuery"}, true},
		{fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "0A000", Message: "cached plan must not change result type"}),
			true},
		{&pgconn.PgError{Code: "0A000", Message: "cached plan must not change result type", Where: "PL/pgSQL"}, false},
		{&pgconn.PgError{Code: "26000", Where: "SQL function"}, false},
		{&pgconn.PgError{Code: "0A000", Message: "FOR UPDATE is not supported"}, false},
		{&pgconn.PgError{Code: "42601"}, false},
		{errors.New("26000"), false},
	} {
		if got := staleNamed(tc.err); got != tc.want {
			t.Errorf("staleNamed(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestNamedHeadCloseFailure(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, c := fakeConn(t, ctx, 1)
	const a, b = "SELECT a", "SELECT b"
	if _, _, err := sendTexts(ctx, c, 1, a); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.unclosed[c.named.nameOf(a)] = true
	s.mu.Unlock()
	_, results, err := sendTexts(ctx, c, 1, b)
	if pgCode(err) != "XX000" || results[0] != skipped || !slices.Equal(c.named.closing, []string{c.named.nameOf(a)}) {
		t.Fatalf("err %v, results %v, closing %v", err, results, c.named.closing)
	}
	s.mu.Lock()
	clear(s.unclosed)
	s.mu.Unlock()
	_, results, err = sendTexts(ctx, c, 1, b)
	if err != nil || string(results[0].Rows[0][0]) != b || len(c.named.closing) != 0 {
		t.Fatalf("err %v, closing %v", err, c.named.closing)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !maps.Equal(s.held, map[string]string{c.named.nameOf(b): b}) {
		t.Fatalf("the server holds %v", s.held)
	}
}
