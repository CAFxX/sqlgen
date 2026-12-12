package mysqlwire

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
)

// The client capability go-sql-driver sets when multiStatements is on: without it the server parses a
// text as ONE statement, so "SELECT 1; DROP TABLE t" is a syntax error instead of two statements.
const clientMultiStatements = 1 << 16

// The commands of the protocol that carry a statement's text.
const (
	comQuery       = 3    // the text protocol
	comStmtPrepare = 0x16 // a server-side prepared statement
)

// fakeServer speaks just enough of the MySQL protocol for go-sql-driver to connect: the handshake (any
// password is accepted), COM_PING, COM_QUIT, and an error for every statement. It records, per connection,
// the capabilities the client asked for, the statements it sent and when the connection was closed.
type fakeServer struct {
	ln    net.Listener
	mu    sync.Mutex
	conns []*fakeSession
}

type fakeSession struct {
	flags      uint32
	statements []fakeStatement // guarded by the server's mu
	closed     chan struct{}
}

type fakeStatement struct {
	command byte
	text    string
}

func startFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *fakeServer) sessions() []*fakeSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*fakeSession(nil), s.conns...)
}

func writePacket(c net.Conn, seq byte, payload []byte) error {
	h := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), seq}
	_, err := c.Write(append(h, payload...))
	return err
}

func readPacket(c net.Conn) (seq byte, payload []byte, err error) {
	var h [4]byte
	if _, err := io.ReadFull(c, h[:]); err != nil {
		return 0, nil, err
	}
	payload = make([]byte, int(h[0])|int(h[1])<<8|int(h[2])<<16)
	_, err = io.ReadFull(c, payload)
	return h[3], payload, err
}

func (s *fakeServer) serve(c net.Conn) {
	sess := &fakeSession{closed: make(chan struct{})}
	defer func() { _ = c.Close(); close(sess.closed) }()
	const caps = 1 | 2 | 4 | 8 | 0x200 | 0x2000 | 0x8000 | clientMultiStatements | 0x20000 | 0x80000
	hs := []byte{10}
	hs = append(hs, "8.4.0-fake\x00"...)
	hs = append(hs, 1, 0, 0, 0)    // connection id
	hs = append(hs, "abcdefgh"...) // auth data, part 1
	hs = append(hs, 0, caps&0xff, caps>>8&0xff, 45, 2, 0, caps>>16&0xff, caps>>24&0xff, 21)
	hs = append(hs, make([]byte, 10)...) // reserved
	hs = append(hs, "ijklmnopqrst\x00"...)
	hs = append(hs, "mysql_native_password\x00"...)
	if writePacket(c, 0, hs) != nil {
		return
	}
	seq, resp, err := readPacket(c)
	if err != nil || len(resp) < 4 {
		return
	}
	sess.flags = binary.LittleEndian.Uint32(resp)
	s.mu.Lock()
	s.conns = append(s.conns, sess)
	s.mu.Unlock()
	ok := []byte{0, 0, 0, 2, 0, 0, 0}
	if writePacket(c, seq+1, ok) != nil {
		return
	}
	for {
		_, cmd, err := readPacket(c)
		if err != nil || len(cmd) == 0 || cmd[0] == 1 { // COM_QUIT
			return
		}
		reply := ok
		if cmd[0] == comQuery || cmd[0] == comStmtPrepare { // refused: the server is found not to run pipelines
			s.mu.Lock()
			sess.statements = append(sess.statements, fakeStatement{cmd[0], string(cmd[1:])})
			s.mu.Unlock()
			reply = append([]byte{0xff, 0xa9, 0x04}, "#HY000fake: no queries here"...) // error 1193
		}
		if writePacket(c, 1, reply) != nil {
			return
		}
	}
}

// waitClosed waits for the server to see the session end (the client closes it asynchronously).
func waitClosed(t *testing.T, s *fakeSession) {
	t.Helper()
	select {
	case <-s.closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the connection was not closed")
	}
}

func (s *fakeServer) statements(sess *fakeSession) []fakeStatement {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(sess.statements)
}

// Every pooled connection negotiates multiStatements, which the batches need, and there is no other connection. A
// caller's text that could stack statements reaches the server as a prepared statement, which it runs as one
// statement or refuses, unless the caller's own configuration allows several. That configuration is not modified,
// and closing the *sql.DB closes the connection.
func TestPooledConnectionsKeepStatementsSingle(t *testing.T) {
	t.Parallel()
	dsn := func(params string) func(addr string) (*sql.DB, error) {
		return func(addr string) (*sql.DB, error) { return OpenDB("u:p@tcp(" + addr + ")/db" + params) }
	}
	fromConfig := func(addr string) (*sql.DB, error) {
		cfg := mysql.NewConfig()
		cfg.Net, cfg.Addr = "tcp", addr
		c, err := Connector(cfg)
		if cfg.MultiStatements {
			return nil, errors.New("Connector modified the caller's config")
		}
		if err != nil {
			return nil, err
		}
		return sql.OpenDB(c), nil
	}
	for _, tc := range []struct {
		name               string
		open               func(addr string) (*sql.DB, error)
		multi, interpolate bool
	}{
		{"OpenDB", dsn(""), false, false},
		{"OpenDB, multiStatements=true", dsn("?multiStatements=true"), true, false},
		{"Connector", fromConfig, false, false},
		{"interpolateParams=true", dsn("?interpolateParams=true"), false, true},
		{"interpolateParams and multiStatements", dsn("?interpolateParams=true&multiStatements=true"), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			srv := startFakeServer(t)
			db, err := tc.open(srv.ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			db.SetMaxOpenConns(1)
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			err = conn.Raw(func(dc any) error { return dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, nil) })
			if !errors.Is(err, genrt.ErrWireNotApplicable) {
				t.Fatalf("a server that refuses the session facts must decline the pipeline: %v", err)
			}
			_ = conn.Close()
			ss := srv.sessions()
			if len(ss) != 1 || ss[0].flags&clientMultiStatements == 0 {
				t.Fatalf("%d connections, want one with multiStatements", len(ss))
			}

			// what the server receives for each statement of the caller's
			type sent struct {
				query string
				args  []any
				want  fakeStatement
			}
			text := func(q string) fakeStatement { return fakeStatement{comQuery, q} }
			prepared := func(q string) fakeStatement { return fakeStatement{comStmtPrepare, q} }
			stacked := prepared("DO 0; DO 0")
			if tc.multi {
				stacked = text("DO 0; DO 0")
			}
			unsafe, safe := prepared("DO ?"), prepared("DO ?") // bound by the server
			if tc.interpolate {
				safe = text("DO 'ab'")
				if tc.multi {
					unsafe = text("DO 'a;b'")
				}
			}
			cases := []sent{
				{"DO 0;", nil, text("DO 0;")},
				{"DO 0; DO 0", nil, stacked},
				{"DO ?", []any{"a;b"}, unsafe},
				{"DO ?", []any{"ab"}, safe},
			}
			run := map[string]func(sent) error{
				"Exec": func(c sent) error { _, err := db.ExecContext(ctx, c.query, c.args...); return err },
				"Query": func(c sent) error {
					rows, err := db.QueryContext(ctx, c.query, c.args...)
					if err == nil {
						err = errors.Join(errors.New("no error"), rows.Close())
					}
					return err
				},
			}
			for method, do := range run {
				for _, c := range cases {
					before := len(srv.statements(ss[0]))
					var me *mysql.MySQLError
					if err := do(c); !errors.As(err, &me) || me.Number != 1193 {
						t.Fatalf("%s %q: %v", method, c.query, err)
					}
					if got := srv.statements(ss[0])[before:]; !slices.Equal(got, []fakeStatement{c.want}) {
						t.Errorf("%s %q %v: the server received %v, want %v", method, c.query, c.args, got, c.want)
					}
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			waitClosed(t, ss[0])
		})
	}
}

// Through sql.Conn.Raw a pooled connection is the sqlgen.WrapConnector wrapper, which forwards what Connector says.
func TestRawConnectionImplementsWhatConnectorDocuments(t *testing.T) {
	t.Parallel()
	srv := startFakeServer(t)
	db, err := OpenDB("u:p@tcp(" + srv.ln.Addr().String() + ")/db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	err = conn.Raw(func(dc any) error {
		if _, ok := dc.(wire.TxPipeliner); !ok {
			t.Errorf("%T is not a wire.TxPipeliner", dc)
		}
		if _, ok := dc.(wire.Pipeliner); !ok {
			t.Errorf("%T is not a wire.Pipeliner", dc)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// OpenDB keeps wire.DefaultMaxIdleConns connections idle, as pgxwire's does: the ones a burst opened beyond that are
// closed, and each of those would cost a handshake and the session read of its first batch when opened again.
func TestOpenDBKeepsIdleConnections(t *testing.T) {
	t.Parallel()
	srv := startFakeServer(t)
	db, err := OpenDB("u:p@tcp(" + srv.ln.Addr().String() + ")/db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	keep := wire.DefaultMaxIdleConns()
	if keep < 4 {
		t.Fatalf("DefaultMaxIdleConns %d, want at least 4", keep)
	}
	held := make([]*sql.Conn, keep+1)
	for i := range held {
		if held[i], err = db.Conn(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range held {
		_ = c.Close()
	}
	if st := db.Stats(); st.Idle != keep || st.MaxIdleClosed != 1 {
		t.Fatalf("%d idle, %d closed; want %d, 1", st.Idle, st.MaxIdleClosed, keep)
	}
}
