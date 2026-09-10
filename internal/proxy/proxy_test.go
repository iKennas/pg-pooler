package proxy

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/iKennas/pg-pooler/internal/pool"
	"github.com/iKennas/pg-pooler/internal/protocol"
)

// mockBackend speaks minimal PostgreSQL backend responses.
func startMockBackend(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go handleMockBackend(c)
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String()
}

func handleMockBackend(c net.Conn) {
	defer c.Close()
	// Startup
	var hdr [4]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		return
	}
	length := int(hdr[0])<<24 | int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
	buf := make([]byte, length-4)
	_, _ = io.ReadFull(c, buf)

	// AuthenticationOk + ReadyForQuery
	sendBackend(c, 'R', []byte{0, 0, 0, 0}) // auth ok stub
	sendReadyForQuery(c)

	for {
		msg, err := protocol.ReadMessage(c)
		if err != nil {
			return
		}
		if msg.Type == protocol.MsgTerminate {
			return
		}
		if msg.Type == protocol.MsgQuery {
			// CommandComplete + ReadyForQuery
			sendBackend(c, 'C', []byte("SELECT 1\x00"))
			sendReadyForQuery(c)
		} else if msg.Type == protocol.MsgSync {
			sendReadyForQuery(c)
		}
	}
}

func sendBackend(w io.Writer, typ byte, body []byte) {
	_ = protocol.WriteMessage(w, typ, body)
}

func sendReadyForQuery(w io.Writer) {
	sendBackend(w, protocol.BackendReadyForQuery, []byte{'I'})
}

func TestProxyHandshakeAndQuery(t *testing.T) {
	backendAddr := startMockBackend(t)

	clientLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer clientLn.Close()

	p := pool.New(pool.Config{MaxConns: 2, Mode: protocol.ModeTransaction})
	srv := &Server{
		ListenAddr:  clientLn.Addr().String(),
		BackendAddr: backendAddr,
		Pool:        p,
	}
	go func() {
		c, _ := clientLn.Accept()
		srv.handleClient(c)
	}()

	client, err := net.Dial("tcp", clientLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Send startup
	startup := protocol.StartupMessage("test", "testdb")
	if _, err := client.Write(startup); err != nil {
		t.Fatal(err)
	}

	// Read until ReadyForQuery
	if err := readUntilReady(client, 2*time.Second); err != nil {
		t.Fatal(err)
	}

	// Simple query
	if err := protocol.WriteMessage(client, protocol.MsgQuery, []byte("SELECT 1\x00")); err != nil {
		t.Fatal(err)
	}
	if err := readUntilReady(client, 2*time.Second); err != nil {
		t.Fatal(err)
	}
}

func readUntilReady(r io.Reader, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		msg, err := protocol.ReadMessage(r)
		if err != nil {
			return err
		}
		if msg.Type == protocol.BackendReadyForQuery {
			return nil
		}
	}
	return io.ErrUnexpectedEOF
}

func TestRelayUntilReady(t *testing.T) {
	backendSrv, backendCli := net.Pipe()
	clientSrv, clientCli := net.Pipe()
	t.Cleanup(func() {
		backendSrv.Close()
		backendCli.Close()
		clientSrv.Close()
		clientCli.Close()
	})

	go func() {
		sendReadyForQuery(backendCli)
		backendCli.Close()
	}()

	done := make(chan error, 1)
	go func() {
		done <- relayUntilReady(clientSrv, backendSrv)
	}()

	msg, err := protocol.ReadMessage(clientCli)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != protocol.BackendReadyForQuery {
		t.Fatalf("expected ReadyForQuery, got %c", msg.Type)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
