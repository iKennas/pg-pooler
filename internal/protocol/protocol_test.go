package protocol

import (
	"bytes"
	"testing"
)

func TestReadWriteMessage(t *testing.T) {
	body := []byte("SELECT 1\x00")
	var buf bytes.Buffer
	if err := WriteMessage(&buf, MsgQuery, body); err != nil {
		t.Fatal(err)
	}
	msg, err := ReadMessage(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != MsgQuery {
		t.Fatalf("type: got %c want Q", msg.Type)
	}
	if string(msg.Body) != string(body) {
		t.Fatalf("body mismatch")
	}
}

func TestStartupMessageAndParseUser(t *testing.T) {
	pkt := StartupMessage("alice", "mydb")
	if len(pkt) < 8 {
		t.Fatal("startup too short")
	}
	// Skip outer length, read inner body
	body := pkt[4:]
	user, err := ParseStartupUser(body)
	if err != nil {
		t.Fatal(err)
	}
	if user != "alice" {
		t.Fatalf("user: got %q want alice", user)
	}
}

func TestIsTransactionBoundary(t *testing.T) {
	if !IsTransactionBoundary(Message{Type: MsgSync}) {
		t.Fatal("Sync should be transaction boundary")
	}
	if IsTransactionBoundary(Message{Type: MsgQuery}) {
		t.Fatal("Query should not be boundary")
	}
}

func TestModeConstants(t *testing.T) {
	if ModeSession != "session" || ModeTransaction != "transaction" {
		t.Fatal("unexpected mode values")
	}
}
