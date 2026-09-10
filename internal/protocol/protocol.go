package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// PostgreSQL wire protocol message types (frontend).
const (
	MsgQuery            byte = 'Q'
	MsgTerminate        byte = 'X'
	MsgSync             byte = 'S'
	MsgParse            byte = 'P'
	MsgBind             byte = 'B'
	MsgExecute          byte = 'E'
	MsgClose            byte = 'C'
	MsgDescribe         byte = 'D'
	MsgFlush            byte = 'H'
	MsgCopyData         byte = 'd'
	MsgCopyDone         byte = 'c'
	MsgCopyFail         byte = 'f'
)

// Backend message types.
const (
	BackendReadyForQuery byte = 'Z'
	BackendError         byte = 'E'
)

// Mode describes pool multiplexing strategy.
type Mode string

const (
	ModeSession     Mode = "session"
	ModeTransaction Mode = "transaction"
)

// Message is a parsed frontend protocol frame.
type Message struct {
	Type byte
	Body []byte
}

// ReadMessage reads one length-prefixed message from r.
func ReadMessage(r io.Reader) (Message, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Message{}, err
	}
	typ := hdr[0]
	length := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	if length < 0 {
		return Message{}, errors.New("invalid message length")
	}
	body := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return Message{}, err
		}
	}
	return Message{Type: typ, Body: body}, nil
}

// WriteMessage writes a frontend message to w.
func WriteMessage(w io.Writer, typ byte, body []byte) error {
	buf := make([]byte, 5+len(body))
	buf[0] = typ
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(body)+4))
	copy(buf[5:], body)
	_, err := w.Write(buf)
	return err
}

// StartupMessage builds a startup packet (protocol 3.0).
func StartupMessage(user, database string) []byte {
	params := []byte{}
	add := func(k, v string) {
		params = append(params, []byte(k)...)
		params = append(params, 0)
		params = append(params, []byte(v)...)
		params = append(params, 0)
	}
	add("user", user)
	add("database", database)
	params = append(params, 0)

	body := make([]byte, 4+len(params))
	binary.BigEndian.PutUint32(body[0:4], 196608) // protocol 3.0
	copy(body[4:], params)

	pkt := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(pkt[0:4], uint32(len(body)+4))
	copy(pkt[4:], body)
	return pkt
}

// ParseStartupUser extracts the user parameter from a startup body.
func ParseStartupUser(body []byte) (string, error) {
	if len(body) < 4 {
		return "", errors.New("startup too short")
	}
	rest := body[4:]
	for i := 0; i < len(rest); {
		end := i
		for end < len(rest) && rest[end] != 0 {
			end++
		}
		if end >= len(rest) {
			break
		}
		key := string(rest[i:end])
		i = end + 1
		end = i
		for end < len(rest) && rest[end] != 0 {
			end++
		}
		if end >= len(rest) {
			break
		}
		val := string(rest[i:end])
		i = end + 1
		if key == "user" {
			return val, nil
		}
	}
	return "", errors.New("user not found in startup")
}

// IsTransactionBoundary reports whether a frontend message ends a transaction
// in extended query protocol (ReadyForQuery follows Sync).
func IsTransactionBoundary(msg Message) bool {
	return msg.Type == MsgSync
}

// String returns a human-readable message label.
func (m Message) String() string {
	return fmt.Sprintf("Message{%c len=%d}", m.Type, len(m.Body))
}
