package session_test

import (
	"encoding/json"
	"errors"
	"testing"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func TestApplyBuildsProjectionInOrder(t *testing.T) {
	t.Parallel()

	projection := session.EmptyProjection()
	for _, event := range []session.Event{
		eventOf(t, 1, session.EventMessage, map[string]string{"id": "u1", "role": "user", "content": "hello"}),
		eventOf(t, 2, session.EventMessage, map[string]string{"id": "a1", "role": "agent", "content": "hi"}),
		eventOf(t, 3, session.EventMessage, map[string]string{"id": "a1", "role": "agent", "content": " there"}),
		eventOf(t, 4, session.EventTool, map[string]string{"id": "tool-1", "title": "shell", "status": "completed"}),
	} {
		var err error
		projection, err = session.Apply(projection, event)
		if err != nil {
			t.Fatalf("apply revision %d: %v", event.Revision, err)
		}
	}
	if projection.Revision != 4 || len(projection.Messages) != 2 || projection.Messages[1].Content != "hi there" {
		t.Fatalf("projection = %#v", projection)
	}
	if projection.Tools["tool-1"].Status != "completed" {
		t.Fatalf("tools = %#v", projection.Tools)
	}
}

func TestApplyRejectsGapsAndLateEventsAfterDelete(t *testing.T) {
	t.Parallel()

	projection := session.EmptyProjection()
	_, err := session.Apply(projection, eventOf(t, 2, session.EventTurn, map[string]string{"status": "running"}))
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("gap error = %v", err)
	}

	projection, err = session.Apply(projection, eventOf(t, 1, session.EventSessionDeleted, map[string]string{}))
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	_, err = session.Apply(projection, eventOf(t, 2, session.EventMessage, map[string]string{"id": "a1", "role": "agent", "content": "late"}))
	if !errors.Is(err, domain.ErrDeleted) {
		t.Fatalf("late event error = %v", err)
	}
}

func eventOf(t *testing.T, revision uint64, eventType session.EventType, value any) session.Event {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return session.Event{Revision: revision, Type: eventType, Payload: payload}
}

func TestApplyRejectsEmptyStatusPayloads(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		eventType session.EventType
		payload   string
	}{
		{"turn empty object", session.EventTurn, `{}`},
		{"turn null status", session.EventTurn, `{"status":null}`},
		{"runtime empty object", session.EventRuntime, `{}`},
		{"runtime null status", session.EventRuntime, `{"status":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			projection := session.EmptyProjection()
			event := session.Event{Revision: 1, Type: tc.eventType, Payload: json.RawMessage(tc.payload)}
			_, err := session.Apply(projection, event)
			if !errors.Is(err, domain.ErrConflict) {
				t.Fatalf("apply %s = %v, want ErrConflict", tc.payload, err)
			}
		})
	}
}

func TestEmptyProjectionSerializesEmptyCollections(t *testing.T) {
	t.Parallel()

	encoded, err := json.Marshal(session.EmptyProjection())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if string(decoded["messages"]) != "[]" {
		t.Errorf("messages = %s, want []", decoded["messages"])
	}
	if string(decoded["tools"]) != "{}" {
		t.Errorf("tools = %s, want {}", decoded["tools"])
	}
}

// Regression: a patch for a toolCallId with no prior creation must be rejected
// with ErrNotFound and must not insert a zero Tool into the projection.
func TestApplyRejectsPatchForUnknownTool(t *testing.T) {
	t.Parallel()

	projection := session.EmptyProjection()
	event := session.Event{
		Revision: 1,
		Type:     session.EventToolPatch,
		Payload:  json.RawMessage(`{"id":"ghost","title":"late"}`),
	}
	_, err := session.Apply(projection, event)
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("apply unknown patch = %v, want ErrNotFound", err)
	}
	if len(projection.Tools) != 0 {
		t.Fatalf("tools = %#v, want empty (no zero tool inserted)", projection.Tools)
	}
}

// Regression: an explicit empty-string title must clear the stored title,
// while an absent title field leaves it untouched.
func TestApplyToolPatchPresenceSemantics(t *testing.T) {
	t.Parallel()

	base := session.EmptyProjection()
	base, err := session.Apply(base, eventOf(t, 1, session.EventTool, map[string]string{"id": "t1", "title": "Old", "status": "running"}))
	if err != nil {
		t.Fatalf("create tool: %v", err)
	}

	// Absent title: status changes, title preserved.
	next, err := session.Apply(base, session.Event{Revision: 2, Type: session.EventToolPatch, Payload: json.RawMessage(`{"id":"t1","status":"completed"}`)})
	if err != nil {
		t.Fatalf("status patch: %v", err)
	}
	if tool := next.Tools["t1"]; tool.Title != "Old" || tool.Status != "completed" {
		t.Fatalf("after status patch = %#v, want title Old status completed", tool)
	}

	// Present empty-string title: title cleared.
	next, err = session.Apply(next, session.Event{Revision: 3, Type: session.EventToolPatch, Payload: json.RawMessage(`{"id":"t1","title":""}`)})
	if err != nil {
		t.Fatalf("empty title patch: %v", err)
	}
	if tool := next.Tools["t1"]; tool.Title != "" || tool.Status != "completed" {
		t.Fatalf("after empty title patch = %#v, want title cleared status completed", tool)
	}
}

// Regression: a patch carrying an explicit empty-string status must be rejected
// with ErrConflict, matching the EventTool branch's allowed-status invariant;
// otherwise canonicalization would persist a blank status that the reducer
// itself rejects on replay.
func TestApplyRejectsPatchWithEmptyStatus(t *testing.T) {
	t.Parallel()

	base := session.EmptyProjection()
	base, err := session.Apply(base, eventOf(t, 1, session.EventTool, map[string]string{"id": "t1", "title": "shell", "status": "running"}))
	if err != nil {
		t.Fatalf("create tool: %v", err)
	}

	_, err = session.Apply(base, session.Event{Revision: 2, Type: session.EventToolPatch, Payload: json.RawMessage(`{"id":"t1","status":""}`)})
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("empty status patch = %v, want ErrConflict", err)
	}
	if tool := base.Tools["t1"]; tool.Status != "running" {
		t.Fatalf("tool status = %q, want running (unchanged)", tool.Status)
	}
}
