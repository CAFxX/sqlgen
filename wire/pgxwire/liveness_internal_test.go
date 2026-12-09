//go:build unix

package pgxwire

import (
	"crypto/tls"
	"net"
	"path/filepath"
	"testing"
)

// pair returns the two ends of a connection on network ("tcp" or "unix").
func pair(t *testing.T, network string) (client, server net.Conn) {
	t.Helper()
	addr := "127.0.0.1:0"
	if network == "unix" {
		addr = filepath.Join(t.TempDir(), "s")
	}
	ln, err := net.Listen(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err = net.Dial(network, ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server = <-accepted
	if server == nil {
		t.Fatal("accept failed")
	}
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return client, server
}

// What a peek shows of each state of a socket, on TCP and on a Unix socket, and that it consumes nothing.
func TestPeekSocket(t *testing.T) {
	t.Parallel()
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			t.Parallel()
			client, server := pair(t, network)
			rc := socketOf(client)
			if st, _ := peekSocket(rc); st != socketQuiet {
				t.Fatalf("a quiet connection: %v", st)
			}
			if _, err := server.Write([]byte("N...")); err != nil {
				t.Fatal(err)
			}
			AwaitReadable(t, client)
			for range 2 { // a peek consumes nothing
				if st, b := peekSocket(rc); st != socketPending || b != 'N' {
					t.Fatalf("data pending: %v %q", st, b)
				}
			}
			buf := make([]byte, 4)
			if _, err := client.Read(buf); err != nil || string(buf) != "N..." {
				t.Fatalf("read %q, %v", buf, err)
			}
			if st, _ := peekSocket(rc); st != socketQuiet {
				t.Fatalf("drained: %v", st)
			}
			_ = server.Close()
			AwaitReadable(t, client)
			if st, _ := peekSocket(rc); st != socketClosed {
				t.Fatalf("closed by the peer: %v", st)
			}
			_ = client.Close()
			if st, _ := peekSocket(rc); st != socketClosed {
				t.Fatalf("closed here: %v", st)
			}
		})
	}
	t.Run("reset", func(t *testing.T) {
		t.Parallel()
		client, server := pair(t, "tcp")
		if err := server.(*net.TCPConn).SetLinger(0); err != nil {
			t.Fatal(err)
		}
		_ = server.Close() // RST
		AwaitReadable(t, client)
		if st, _ := peekSocket(socketOf(client)); st != socketClosed {
			t.Fatalf("reset: %v", st)
		}
	})
	if st, _ := peekSocket(nil); st != socketUnknown {
		t.Fatalf("no socket: %v", st)
	}
}

// opaqueConn hides the connection it wraps.
type opaqueConn struct{ net.Conn }

// socketOf looks through *tls.Conn and other NetConn wrappers, and finds nothing under one that hides its
// connection, or under one that is no socket.
func TestSocketOf(t *testing.T) {
	t.Parallel()
	client, _ := pair(t, "tcp")
	if socketOf(tls.Client(client, &tls.Config{})) == nil {
		t.Fatal("not found under *tls.Conn")
	}
	if socketOf(opaqueConn{client}) != nil {
		t.Fatal("found under a wrapper that hides it")
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if socketOf(a) != nil {
		t.Fatal("found under net.Pipe")
	}
	var deep net.Conn = client
	for range maxConnWrappers {
		deep = tls.Client(deep, &tls.Config{})
	}
	if socketOf(deep) != nil {
		t.Fatal("looked through more than maxConnWrappers wrappers")
	}
	_ = client.Close()
	if socketOf(client) == nil {
		t.Fatal("a closed socket is still one: the peek reports it closed")
	}
}
