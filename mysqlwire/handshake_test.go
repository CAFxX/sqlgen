package mysqlwire

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen/runtime/rt"
	"github.com/CAFxX/sqlgen/runtime/wire"
)

// The client capability go-sql-driver sets when multiStatements is on: without it the server parses a
// text as ONE statement, so "SELECT 1; DROP TABLE t" is a syntax error instead of two statements.
const clientMultiStatements = 1 << 16

// fakeServer speaks just enough of the MySQL protocol for go-sql-driver to connect: the handshake (any
// password is accepted), COM_PING, COM_QUIT, and an error for every query. It records, per connection,
// the capabilities the client asked for and when the connection was closed.
type fakeServer struct {
	ln    net.Listener
	mu    sync.Mutex
	conns []*fakeSession
}

type fakeSession struct {
	flags  uint32
	closed chan struct{}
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
		if cmd[0] == 3 { // COM_QUERY: refused, so a companion finds the server not capable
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

// The pooled connections keep the configuration as given (multiStatements off unless the DSN turns it on),
// a pipeline's companion has it on, the caller's config is not modified, and closing the *sql.DB closes
// both kinds of connection.
func TestPooledConnectionsKeepTheirMultiStatementsSetting(t *testing.T) {
	t.Parallel()
	srv := startFakeServer(t)
	ctx := context.Background()
	open := []struct {
		name      string
		open      func() (*sql.DB, error)
		userMulti bool
	}{
		{"OpenDB, default", func() (*sql.DB, error) { return OpenDB("u:p@tcp(" + srv.ln.Addr().String() + ")/db") }, false},
		{"OpenDB, multiStatements=true", func() (*sql.DB, error) {
			return OpenDB("u:p@tcp(" + srv.ln.Addr().String() + ")/db?multiStatements=true")
		}, true},
		{"Connector", func() (*sql.DB, error) {
			cfg := mysql.NewConfig()
			cfg.Net, cfg.Addr = "tcp", srv.ln.Addr().String()
			c, err := Connector(cfg)
			if cfg.MultiStatements {
				return nil, errors.New("Connector modified the caller's config")
			}
			if err != nil {
				return nil, err
			}
			return sql.OpenDB(c), nil
		}, false},
	}
	for i, tc := range open {
		t.Run(tc.name, func(t *testing.T) {
			db, err := tc.open()
			if err != nil {
				t.Fatal(err)
			}
			if err := db.PingContext(ctx); err != nil {
				t.Fatal(err)
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			err = conn.Raw(func(dc any) error {
				return dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, nil)
			})
			if !errors.Is(err, rt.ErrWireNotApplicable) {
				t.Fatalf("a server that refuses the session facts must decline the pipeline: %v", err)
			}
			_ = conn.Close()
			ss := srv.sessions()[2*i:]
			if len(ss) != 2 {
				t.Fatalf("%d connections, want the pooled one and its companion", len(ss))
			}
			if got := ss[0].flags&clientMultiStatements != 0; got != tc.userMulti {
				t.Fatalf("pooled connection: multiStatements = %v, want %v", got, tc.userMulti)
			}
			if ss[1].flags&clientMultiStatements == 0 {
				t.Fatal("the companion must have multiStatements")
			}
			// the companion of a server that cannot run pipelines is closed at once
			waitClosed(t, ss[1])
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			waitClosed(t, ss[0])
		})
	}
}
