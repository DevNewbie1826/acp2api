package main

import (
	"bytes"
	"encoding/json"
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

func decodeLast(t *testing.T, raw []byte, destination *map[string]any) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(destination); err != nil {
		t.Fatalf("decode output: %v; raw=%s", err, raw)
	}
}
