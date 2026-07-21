package bridge

import (
	"encoding/json"
	"testing"

	"acp2api/internal/session"
)

func TestNormalizeMessageAbsentIDAssignsKey(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}`)
	eventType, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventMessage {
		t.Fatalf("event type = %s", eventType)
	}
	var decoded struct {
		ID      string `json:"id"`
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.ID == "" {
		t.Fatal("absent messageId must be assigned a non-empty key")
	}
	if decoded.Role != "agent" || decoded.Content != "hi" {
		t.Fatalf("payload = %+v", decoded)
	}
}

func TestNormalizeMessageNullIDAssignsKey(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"user_message_chunk","messageId":null,"content":{"type":"text","text":"yo"}}`)
	eventType, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventMessage {
		t.Fatalf("event type = %s", eventType)
	}
	var decoded struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.ID == "" {
		t.Fatal("null messageId must be assigned a non-empty key")
	}
	if decoded.Role != "user" {
		t.Fatalf("role = %s", decoded.Role)
	}
}

func TestNormalizeMessageSuppliedIDPreserved(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"msg-1","content":{"type":"text","text":"hi"}}`)
	_, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	var decoded struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.ID != "msg-1" {
		t.Fatalf("supplied id = %s, want msg-1", decoded.ID)
	}
}
