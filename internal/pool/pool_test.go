package pool

import (
	"net"
	"testing"
	"time"

	"github.com/iKennas/pg-pooler/internal/protocol"
)

func testDialer(t *testing.T) func() (net.Conn, error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = conn.Read(make([]byte, 4096))
			}(c)
		}
	}()
	addr := ln.Addr().String()
	return func() (net.Conn, error) {
		return net.Dial("tcp", addr)
	}
}

func TestPoolAcquireRelease(t *testing.T) {
	p := New(Config{MaxConns: 2, Mode: protocol.ModeTransaction})
	dial := testDialer(t)

	c1, err := p.Acquire(dial)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := p.Acquire(dial)
	if err != nil {
		t.Fatal(err)
	}
	if p.Len() != 2 {
		t.Fatalf("len: got %d want 2", p.Len())
	}

	_, err = p.Acquire(dial)
	if err != ErrPoolExhausted {
		t.Fatalf("expected exhausted, got %v", err)
	}

	p.Release(c1)
	c3, err := p.Acquire(dial)
	if err != nil {
		t.Fatal(err)
	}
	if c3.ID() != c1.ID() {
		t.Fatalf("expected reuse of c1")
	}

	p.Release(c2)
	p.Release(c3)
	total, inUse, _ := p.Stats()
	if total != 2 || inUse != 0 {
		t.Fatalf("stats: total=%d inUse=%d", total, inUse)
	}
}

func TestPoolSessionMode(t *testing.T) {
	p := New(Config{MaxConns: 1, Mode: protocol.ModeSession, WaitTimeout: 50 * time.Millisecond})
	dial := testDialer(t)

	c, err := p.Acquire(dial)
	if err != nil {
		t.Fatal(err)
	}
	p.Release(c)
	if !c.InUse() {
		t.Fatal("session mode Release should not return connection")
	}
	p.ReleaseSession(c)
	if c.InUse() {
		t.Fatal("ReleaseSession should free connection")
	}
}
