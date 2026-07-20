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

func TestSnapshotReplaysAsEquivalentProjection(t *testing.T) {
	t.Parallel()

	current := session.EmptyProjection()
	current, err := session.Apply(current, eventOf(t, 1, session.EventTurn, map[string]string{"status": "completed"}))
	if err != nil {
		t.Fatalf("turn: %v", err)
	}
	event, err := session.SnapshotEvent(2, current)
	if err != nil {
		t.Fatalf("snapshot event: %v", err)
	}
	next, err := session.Apply(current, event)
	if err != nil {
		t.Fatalf("apply snapshot: %v", err)
	}
	if next.Revision != 2 || next.Turn != "completed" {
		t.Fatalf("projection = %#v", next)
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
