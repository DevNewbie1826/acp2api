package bridge

import (
	"encoding/json"
	"errors"
	"testing"

	"acp2api/internal/domain"
)

func TestNormalizeUnsupportedVariant(t *testing.T) {
	t.Parallel()
	for _, variant := range []string{"plan", "agent_thought_chunk", "usage_update", "current_mode_update", ""} {
		raw := json.RawMessage(`{"sessionUpdate":"` + variant + `"}`)
		_, _, err := normalizeACPUpdate(raw)
		if !errors.Is(err, domain.ErrUnsupported) {
			t.Fatalf("variant %q: err = %v, want ErrUnsupported", variant, err)
		}
	}
}

func TestNormalizeImageContentRejected(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"m1","content":{"type":"image","data":"abc"}}`)
	_, _, err := normalizeACPUpdate(raw)
	if !errors.Is(err, domain.ErrUnsupported) {
		t.Fatalf("image content: err = %v, want ErrUnsupported", err)
	}
}

func TestNormalizeResourceContentRejected(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"m1","content":{"type":"resource","uri":"file:///x"}}`)
	_, _, err := normalizeACPUpdate(raw)
	if !errors.Is(err, domain.ErrUnsupported) {
		t.Fatalf("resource content: err = %v, want ErrUnsupported", err)
	}
}

func TestNormalizeTextContentRetained(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"m1","content":{"type":"text","text":"hello"}}`)
	_, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	var decoded struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.Content != "hello" {
		t.Fatalf("content = %q, want hello", decoded.Content)
	}
}

func TestNormalizeLegacyStringContentRetained(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"m1","content":"legacy text"}`)
	_, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	var decoded struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.Content != "legacy text" {
		t.Fatalf("content = %q, want legacy text", decoded.Content)
	}
}

func TestNormalizeNullContentEmpty(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"m1","content":null}`)
	_, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	var decoded struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.Content != "" {
		t.Fatalf("content = %q, want empty", decoded.Content)
	}
}
