package bridge

import (
	"encoding/json"
	"errors"
	"testing"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func TestNormalizeToolCallUpdateOmitsStatus(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"tool_call_update","toolCallId":"t1","title":"New Title"}`)
	eventType, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventToolPatch {
		t.Fatalf("event type = %s, want tool_patch", eventType)
	}
	// Applying the patch to a completed tool must keep it completed.
	current := session.Projection{
		Revision: 0,
		Tools:    map[string]session.Tool{"t1": {ID: "t1", Title: "Old", Status: "completed"}},
	}
	next, err := session.Apply(current, session.Event{Revision: 1, Type: eventType, Payload: payload})
	if err != nil {
		t.Fatalf("apply patch: %v", err)
	}
	tool := next.Tools["t1"]
	if tool.Status != "completed" {
		t.Fatalf("status = %s, want completed (status omitted in update)", tool.Status)
	}
	if tool.Title != "New Title" {
		t.Fatalf("title = %s, want New Title", tool.Title)
	}
}

// TestNormalizeToolCallUpdateExplicitEmptyTitle verifies that an explicit
// empty-string title ("title": "") patches the tool title to empty, while an
// absent title leaves it untouched.
func TestNormalizeToolCallUpdateExplicitEmptyTitle(t *testing.T) {
	t.Parallel()
	// Explicit empty title must patch.
	raw := json.RawMessage(`{"sessionUpdate":"tool_call_update","toolCallId":"t1","title":""}`)
	eventType, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventToolPatch {
		t.Fatalf("event type = %s, want tool_patch", eventType)
	}
	current := session.Projection{
		Revision: 0,
		Tools:    map[string]session.Tool{"t1": {ID: "t1", Title: "Old", Status: "running"}},
	}
	next, err := session.Apply(current, session.Event{Revision: 1, Type: eventType, Payload: payload})
	if err != nil {
		t.Fatalf("apply patch: %v", err)
	}
	if next.Tools["t1"].Title != "" {
		t.Fatalf("title = %q, want empty (explicit empty-string patch)", next.Tools["t1"].Title)
	}
	if next.Tools["t1"].Status != "running" {
		t.Fatalf("status = %q, want running (absent status must not patch)", next.Tools["t1"].Status)
	}
}

// TestNormalizeToolCallUpdateNullTitleOmitted verifies that a JSON null title
// is treated as absent (nil pointer), leaving the existing title untouched.
func TestNormalizeToolCallUpdateNullTitleOmitted(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"tool_call_update","toolCallId":"t1","title":null}`)
	eventType, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventToolPatch {
		t.Fatalf("event type = %s, want tool_patch", eventType)
	}
	current := session.Projection{
		Revision: 0,
		Tools:    map[string]session.Tool{"t1": {ID: "t1", Title: "Keep", Status: "running"}},
	}
	next, err := session.Apply(current, session.Event{Revision: 1, Type: eventType, Payload: payload})
	if err != nil {
		t.Fatalf("apply patch: %v", err)
	}
	if next.Tools["t1"].Title != "Keep" {
		t.Fatalf("title = %q, want Keep (null title must not patch)", next.Tools["t1"].Title)
	}
}

// TestNormalizeToolCallUpdateRejectsEmptyStatus verifies that an explicit
// empty-string status ("status": "") is rejected at normalization time, so a
// malformed ACP notification cannot patch a retained tool to an empty status
// (the EventTool path already rejects empty statuses in the reducer).
func TestNormalizeToolCallUpdateRejectsEmptyStatus(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":""}`)
	_, _, err := normalizeACPUpdate(raw)
	if !errors.Is(err, domain.ErrInvalidStatus) {
		t.Fatalf("normalize error = %v, want ErrInvalidStatus", err)
	}
}

// TestNormalizeToolCallUpdateEmptyTitleStillValid verifies that an explicit
// empty-string title remains a valid patch (presence semantics) even though an
// empty status is rejected.
func TestNormalizeToolCallUpdateEmptyTitleStillValid(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"tool_call_update","toolCallId":"t1","title":""}`)
	eventType, _, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventToolPatch {
		t.Fatalf("event type = %s, want tool_patch", eventType)
	}
}

func TestNormalizeToolCallCreationDefaultsPending(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage(`{"sessionUpdate":"tool_call","toolCallId":"t2","title":"Run"}`)
	eventType, payload, err := normalizeACPUpdate(raw)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if eventType != session.EventTool {
		t.Fatalf("event type = %s, want tool", eventType)
	}
	var decoded struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.Status != "pending" {
		t.Fatalf("status = %s, want pending", decoded.Status)
	}
}
