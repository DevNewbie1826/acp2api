package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestServerCreatesAndDeletesSession(t *testing.T) {
	var output bytes.Buffer
	server := newServer(&output)
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`1`),
		Method:  "session/new",
		Params:  json.RawMessage(`{"cwd":"/work"}`),
	})

	var created map[string]any
	decodeLast(t, output.Bytes(), &created)
	result := created["result"].(map[string]any)
	sessionID := result["sessionId"].(string)
	if !strings.HasSuffix(sessionID, "-1") {
		t.Fatalf("session ID = %q", sessionID)
	}

	output.Reset()
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`2`),
		Method:  "session/delete",
		Params:  json.RawMessage(`{"sessionId":"` + sessionID + `"}`),
	})
	output.Reset()
	server.handle(request{JSONRPC: "2.0", ID: json.RawMessage(`3`), Method: "session/list", Params: json.RawMessage(`{}`)})
	var listed map[string]any
	decodeLast(t, output.Bytes(), &listed)
	sessions := listed["result"].(map[string]any)["sessions"].([]any)
	if len(sessions) != 0 {
		t.Fatalf("sessions = %#v", sessions)
	}
}

func TestServerRejectsUnknownMethod(t *testing.T) {
	var output bytes.Buffer
	server := newServer(&output)
	server.handle(request{JSONRPC: "2.0", ID: json.RawMessage(`1`), Method: "unknown"})
	var response map[string]any
	decodeLast(t, output.Bytes(), &response)
	if response["error"] == nil {
		t.Fatalf("response = %#v", response)
	}
}

func TestServerRejectsSessionWithoutCWD(t *testing.T) {
	var output bytes.Buffer
	server := newServer(&output)
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`1`),
		Method:  "session/new",
		Params:  json.RawMessage(`{}`),
	})
	var response map[string]any
	decodeLast(t, output.Bytes(), &response)
	errorBody := response["error"].(map[string]any)
	if errorBody["code"] != float64(-32602) {
		t.Fatalf("error = %#v", errorBody)
	}
}

func TestServerRestoresUnknownSessionOnLoad(t *testing.T) {
	var output bytes.Buffer
	server := newServer(&output)
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`1`),
		Method:  "session/load",
		Params:  json.RawMessage(`{"sessionId":"persisted-session","cwd":"/work"}`),
	})
	var loaded map[string]any
	decodeLast(t, output.Bytes(), &loaded)
	if loaded["error"] != nil {
		t.Fatalf("load response = %#v", loaded)
	}
	server.mu.Lock()
	restored := server.sessions["persisted-session"]
	server.mu.Unlock()
	if restored == nil || restored.cwd != "/work" {
		t.Fatalf("restored session = %#v", restored)
	}
}

func TestLoadDeletedSessionReturnsError(t *testing.T) {
	var output bytes.Buffer
	server := newServer(&output)
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`1`),
		Method:  "session/new",
		Params:  json.RawMessage(`{"cwd":"/work"}`),
	})
	var created map[string]any
	decodeLast(t, output.Bytes(), &created)
	sessionID := created["result"].(map[string]any)["sessionId"].(string)

	output.Reset()
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`2`),
		Method:  "session/delete",
		Params:  json.RawMessage(`{"sessionId":"` + sessionID + `"}`),
	})

	output.Reset()
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`3`),
		Method:  "session/load",
		Params:  json.RawMessage(`{"sessionId":"` + sessionID + `","cwd":"/work"}`),
	})
	var loaded map[string]any
	decodeLast(t, output.Bytes(), &loaded)
	errBody, ok := loaded["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected error for deleted session load, got %#v", loaded)
	}
	if errBody["code"] != float64(-32004) {
		t.Fatalf("error code = %v, want -32004", errBody["code"])
	}
}

func TestNewSessionSkipsCollidingRestoredID(t *testing.T) {
	var output bytes.Buffer
	server := newServer(&output)
	collideID := fmt.Sprintf("fake-%d-2", os.Getpid())

	// Restore a session with an ID that newSession would allocate on its second call.
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`1`),
		Method:  "session/load",
		Params:  json.RawMessage(`{"sessionId":"` + collideID + `","cwd":"/restored"}`),
	})

	// Seed a message so we can detect overwrite.
	server.mu.Lock()
	server.sessions[collideID].messages = append(server.sessions[collideID].messages, fakeMessage{id: "m1", role: "user", content: "hello"})
	server.mu.Unlock()

	// Create two sessions; the second allocation would collide without the fix.
	output.Reset()
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`2`),
		Method:  "session/new",
		Params:  json.RawMessage(`{"cwd":"/a"}`),
	})
	server.handle(request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`3`),
		Method:  "session/new",
		Params:  json.RawMessage(`{"cwd":"/b"}`),
	})

	// The restored session must retain its message (not overwritten).
	server.mu.Lock()
	restored := server.sessions[collideID]
	msgCount := -1
	if restored != nil {
		msgCount = len(restored.messages)
	}
	server.mu.Unlock()
	if restored == nil || msgCount != 1 {
		t.Fatalf("restored session overwritten: messages=%d", msgCount)
	}
}

func decodeLast(t *testing.T, raw []byte, destination *map[string]any) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(destination); err != nil {
		t.Fatalf("decode output: %v; raw=%s", err, raw)
	}
}
