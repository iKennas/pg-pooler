package proxy

import (
	"io"
	"log"
	"net"

	"github.com/iKennas/pg-pooler/internal/pool"
	"github.com/iKennas/pg-pooler/internal/protocol"
)

// Server accepts client connections and multiplexes them through a pool.
type Server struct {
	ListenAddr  string
	BackendAddr string
	Pool        *pool.Pool
}

// ListenAndServe starts the proxy listener.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.ListenAddr)
	if err != nil {
		return err
	}
	log.Printf("pg-pooler listening on %s -> %s (mode=%s)", s.ListenAddr, s.BackendAddr, s.Pool.Mode())
	for {
		client, err := ln.Accept()
		if err != nil {
			return err
		}
		go s.handleClient(client)
	}
}

func (s *Server) handleClient(client net.Conn) {
	defer client.Close()

	// Read startup packet (special: no type byte).
	var hdr [4]byte
	if _, err := io.ReadFull(client, hdr[:]); err != nil {
		return
	}
	length := int(hdr[0])<<24 | int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
	if length < 4 {
		return
	}
	startup := make([]byte, length-4)
	if _, err := io.ReadFull(client, startup); err != nil {
		return
	}

	dial := func() (net.Conn, error) {
		return net.Dial("tcp", s.BackendAddr)
	}
	backend, err := s.Pool.Acquire(dial)
	if err != nil {
		log.Printf("pool acquire: %v", err)
		return
	}
	defer func() {
		if s.Pool.Mode() == protocol.ModeSession {
			s.Pool.ReleaseSession(backend)
		} else {
			s.Pool.Release(backend)
		}
	}()

	// Forward startup to backend.
	if _, err := backend.Raw().Write(append(hdr[:], startup...)); err != nil {
		return
	}

	// Relay backend auth response until ReadyForQuery or Error.
	if err := relayUntilReady(client, backend.Raw()); err != nil {
		return
	}

	// Multiplex queries.
	for {
		msg, err := protocol.ReadMessage(client)
		if err != nil {
			return
		}
		if msg.Type == protocol.MsgTerminate {
			_ = protocol.WriteMessage(backend.Raw(), msg.Type, msg.Body)
			return
		}
		if err := protocol.WriteMessage(backend.Raw(), msg.Type, msg.Body); err != nil {
			return
		}
		if err := relayUntilReady(client, backend.Raw()); err != nil {
			return
		}
		if s.Pool.Mode() == protocol.ModeTransaction && protocol.IsTransactionBoundary(msg) {
			s.Pool.Release(backend)
			backend, err = s.Pool.Acquire(dial)
			if err != nil {
				return
			}
		}
	}
}

func relayUntilReady(client, backend net.Conn) error {
	for {
		msg, err := protocol.ReadMessage(backend)
		if err != nil {
			return err
		}
		if err := protocol.WriteMessage(client, msg.Type, msg.Body); err != nil {
			return err
		}
		if msg.Type == protocol.BackendReadyForQuery || msg.Type == protocol.BackendError {
			return nil
		}
	}
}
