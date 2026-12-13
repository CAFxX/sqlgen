//go:build unix

package pgxwire_test

// The check of a reused connection (liveness.go) against a scripted backend that can close, reset or talk on an
// idle connection on demand: what a reuse costs (pings), and that a connection the server closed is replaced
// before a request is written on it.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/CAFxX/sqlgen/wire"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// idleBackend answers simple-protocol queries, counting the pings ("-- ping") and the other queries of each
// session.
type idleBackend struct {
	tls      *tls.Config // nil: no TLS
	sessions chan *idleSession
}

type idleSession struct {
	conn           net.Conn // what the protocol runs on (TLS or not)
	tcp            *net.TCPConn
	pings, queries atomic.Int64
	mu             sync.Mutex // serializes the session's writes: its loop's and the test's
	be             *pgproto3.Backend
	done           chan struct{} // closed when the session's loop ends
}

// send writes msgs to the client, outside any query: what a server sends on an idle connection.
func (s *idleSession) send(msgs ...pgproto3.BackendMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range msgs {
		s.be.Send(m)
	}
	return s.be.Flush()
}

// sendOK is send on the test's goroutine.
func (s *idleSession) sendOK(t *testing.T, msgs ...pgproto3.BackendMessage) {
	t.Helper()
	if err := s.send(msgs...); err != nil {
		t.Fatal(err)
	}
}

func (b *idleBackend) serve(t *testing.T, tcp *net.TCPConn) {
	s := &idleSession{conn: tcp, tcp: tcp, done: make(chan struct{})}
	defer close(s.done)
	defer tcp.Close()
	s.be = pgproto3.NewBackend(tcp, tcp)
	m, err := s.be.ReceiveStartupMessage()
	if err != nil {
		return
	}
	if _, ok := m.(*pgproto3.SSLRequest); ok {
		if b.tls == nil {
			_, _ = tcp.Write([]byte{'N'})
		} else {
			_, _ = tcp.Write([]byte{'S'})
			tc := tls.Server(tcp, b.tls)
			if tc.Handshake() != nil {
				return
			}
			s.conn = tc
			s.be = pgproto3.NewBackend(tc, tc)
		}
		if m, err = s.be.ReceiveStartupMessage(); err != nil {
			return
		}
	}
	if _, ok := m.(*pgproto3.StartupMessage); !ok {
		// a CancelRequest: pgx cancels what it waited for when a connection fails under it (a ping on a
		// closed one)
		return
	}
	err = s.send(&pgproto3.AuthenticationOk{},
		&pgproto3.ParameterStatus{Name: "server_version", Value: "16.0"},
		&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"},
		&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"},
		&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err != nil {
		return
	}
	select {
	case b.sessions <- s:
	default: // a test that takes its sessions opens a few; one that opens many takes none
	}
	for {
		msg, err := s.be.Receive()
		if err != nil {
			return // the client left, or the test closed the session
		}
		q, ok := msg.(*pgproto3.Query)
		if !ok {
			return // Terminate
		}
		var answer pgproto3.BackendMessage = &pgproto3.CommandComplete{CommandTag: []byte("SET")}
		if q.String == "-- ping" {
			s.pings.Add(1)
			answer = &pgproto3.EmptyQueryResponse{}
		} else {
			s.queries.Add(1)
		}
		s.mu.Lock()
		s.be.Send(answer)
		s.be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		err = s.be.Flush()
		s.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// dialed is a client connection, counting the requests the client writes on it (anything but Terminate, when not
// encrypted) and its turns (a write, then an answer). It hides the socket under it (no NetConn): netConnOf shows it.
type dialed struct {
	net.Conn
	requests, turns atomic.Int64
	wrote           atomic.Bool
}

func (d *dialed) Write(p []byte) (int, error) {
	if len(p) > 0 && p[0] != 'X' {
		d.requests.Add(1)
	}
	d.wrote.Store(true)
	return d.Conn.Write(p)
}

func (d *dialed) Read(p []byte) (int, error) {
	n, err := d.Conn.Read(p)
	if n > 0 && d.wrote.Swap(false) {
		d.turns.Add(1)
	}
	return n, err
}

type netConnOf struct{ *dialed }

func (n netConnOf) NetConn() net.Conn { return n.dialed.Conn }

// recordDials makes cfg dial through dialed, and returns the connections it made, in order.
func recordDials(cfg *pgx.ConnConfig, hide bool) func() []*dialed {
	var mu sync.Mutex
	var conns []*dialed
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		d := &dialed{Conn: c}
		mu.Lock()
		conns = append(conns, d)
		mu.Unlock()
		if hide {
			return d, nil
		}
		return netConnOf{d}, nil
	}
	return func() []*dialed {
		mu.Lock()
		defer mu.Unlock()
		return append([]*dialed(nil), conns...)
	}
}

// start serves b on a loopback port and returns a pool over it (OpenDBConfig), its queries sent in the simple
// protocol, and the client ends of its connections in the order they were made.
func (b *idleBackend) start(t *testing.T, hide bool, opts ...pgxwire.Option) (*sql.DB, func() []*dialed) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b.sessions = make(chan *idleSession, 8)
	var wg sync.WaitGroup
	t.Cleanup(func() { _ = ln.Close(); wg.Wait() })
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() { b.serve(t, c.(*net.TCPConn)) })
		}
	})
	sslmode := "disable"
	if b.tls != nil {
		sslmode = "require"
	}
	cfg, err := pgx.ParseConfig("postgres://u@" + ln.Addr().String() + "/db?sslmode=" + sslmode)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conns := recordDials(cfg, hide)
	db := pgxwire.OpenDBConfig(cfg, opts...)
	t.Cleanup(func() { _ = db.Close() })
	return db, conns
}

func (b *idleBackend) session(t *testing.T) *idleSession {
	t.Helper()
	select {
	case s := <-b.sessions:
		return s
	case <-time.After(10 * time.Second):
		t.Fatal("no session")
		return nil
	}
}

func execOK(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "SET x = 1"); err != nil {
		t.Fatal(err)
	}
}

// selfSigned is a server TLS configuration with a throwaway certificate.
func selfSigned(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
}

// A reused connection costs no turn when nothing happened to it, on TCP and over TLS; WithPingAfterIdle(0)
// pings it every time, also where the socket is hidden (decideReuse's tests cover pgx's one-second rule there).
func TestReuseCostsNoTurn(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		tls   bool
		hide  bool
		opts  []pgxwire.Option
		pings int64
	}{
		{name: "tcp"},
		{name: "tls", tls: true},
		{name: "ping always", opts: []pgxwire.Option{pgxwire.WithPingAfterIdle(0)}, pings: 2},
		{name: "ping always, hidden socket", hide: true, opts: []pgxwire.Option{pgxwire.WithPingAfterIdle(0)},
			pings: 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			b := &idleBackend{}
			if c.tls {
				b.tls = selfSigned(t)
			}
			db, _ := b.start(t, c.hide, c.opts...)
			db.SetMaxOpenConns(1)
			for range 3 {
				execOK(t, db)
			}
			s := b.session(t)
			if s.queries.Load() != 3 || s.pings.Load() != c.pings {
				t.Fatalf("%d queries, %d pings; want 3, %d", s.queries.Load(), s.pings.Load(), c.pings)
			}
			if st := db.Stats(); st.OpenConnections != 1 {
				t.Fatalf("%d connections", st.OpenConnections)
			}
		})
	}
}

// A connection the server closed while it was idle is replaced before anything is written on it, and the request
// that would have used it succeeds on a new one: the server closed it (FIN), reset it (RST), or terminated the
// session (a FATAL ErrorResponse, then FIN: pg_terminate_backend, idle_session_timeout). Over TLS the peek sees the
// TLS alert as data pending: the connection is pinged, and the ping fails on it instead of the request. Data a live
// server sent on the idle connection (a notice) costs a ping, and the connection is kept.
func TestServerClosedIdleConnectionIsReplaced(t *testing.T) {
	t.Parallel()
	fatal := &pgproto3.ErrorResponse{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "57P01",
		Message: "terminating connection due to administrator command"}
	notice := &pgproto3.NoticeResponse{Severity: "NOTICE", SeverityUnlocalized: "NOTICE", Code: "00000",
		Message: "a notice"}
	for _, c := range []struct {
		name     string
		tls      bool
		act      func(t *testing.T, s *idleSession)
		replaced bool  // the connection is replaced
		written  int64 // the requests the client writes on the first connection after the act (a ping, ...)
		pings    int64 // the first session's
	}{
		{name: "fin", act: func(_ *testing.T, s *idleSession) { _ = s.tcp.Close() }, replaced: true},
		{name: "rst", act: func(t *testing.T, s *idleSession) {
			if err := s.tcp.SetLinger(0); err != nil {
				t.Fatal(err)
			}
			_ = s.tcp.Close()
		}, replaced: true},
		{name: "fatal", act: func(t *testing.T, s *idleSession) { s.sendOK(t, fatal); _ = s.tcp.Close() },
			replaced: true},
		{name: "tls close", tls: true, act: func(_ *testing.T, s *idleSession) { _ = s.conn.Close() }, replaced: true,
			written: -1}, // encrypted: not counted
		{name: "notice", act: func(t *testing.T, s *idleSession) { s.sendOK(t, notice) }, written: 2, pings: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			b := &idleBackend{}
			if c.tls {
				b.tls = selfSigned(t)
			}
			db, conns := b.start(t, false)
			db.SetMaxOpenConns(1)
			execOK(t, db)
			first := b.session(t)
			c.act(t, first)
			client := conns()[0]
			pgxwire.AwaitReadable(t, client.Conn)
			before := client.requests.Load()
			execOK(t, db)
			if got := client.requests.Load() - before; c.written >= 0 && got != c.written {
				t.Fatalf("%d requests written on the first connection after the server acted, want %d", got, c.written)
			}
			if c.pings != first.pings.Load() {
				t.Fatalf("%d pings on the first session, want %d", first.pings.Load(), c.pings)
			}
			if !c.replaced {
				if first.queries.Load() != 2 || len(conns()) != 1 {
					t.Fatalf("%d queries on the first session, %d connections", first.queries.Load(), len(conns()))
				}
				return
			}
			<-first.done
			if first.queries.Load() != 1 {
				t.Fatalf("%d queries on the first session", first.queries.Load())
			}
			if second := b.session(t); second.queries.Load() != 1 || second.pings.Load() != 0 {
				t.Fatalf("the new session: %d queries, %d pings", second.queries.Load(), second.pings.Load())
			}
			if n := len(b.sessions); n != 0 {
				t.Fatalf("%d more sessions", n)
			}
		})
	}
}

// OpenDBConfig keeps wire.DefaultMaxIdleConns connections idle: the ones a burst opened beyond that are closed.
func TestOpenDBKeepsIdleConnections(t *testing.T) {
	t.Parallel()
	b := &idleBackend{}
	db, _ := b.start(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	keep := wire.DefaultMaxIdleConns()
	if keep < 4 {
		t.Fatalf("DefaultMaxIdleConns %d, want at least 4", keep)
	}
	held := make([]*sql.Conn, keep+1)
	for i := range held {
		var err error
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
