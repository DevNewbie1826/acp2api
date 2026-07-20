package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func TestStorePersistsOrderedEventsAndTombstones(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	database, value := seededStore(t)
	payload, err := session.EncodePayload(map[string]string{"id": "m1", "role": "user", "content": "hello"})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	event, projection, err := database.AppendEvent(ctx, value.session.ID(), session.EventMessage, payload)
	if err != nil {
		t.Fatalf("append event: %v", err)
	}
	if event.Revision != 1 || projection.Revision != 1 || len(projection.Messages) != 1 {
		t.Fatalf("event/projection = %#v / %#v", event, projection)
	}

	events, truncated, err := database.EventsAfter(ctx, value.session.ID(), 0)
	if err != nil || truncated || len(events) != 1 || events[0].Revision != 1 {
		t.Fatalf("events = %#v, truncated = %t, err = %v", events, truncated, err)
	}
	if _, err := database.TombstoneSession(ctx, value.session.ID(), nil); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, value.session.ID(), session.EventTurn, raw(t, map[string]string{"status": "running"})); !errors.Is(err, domain.ErrDeleted) {
		t.Fatalf("late append error = %v, want ErrDeleted", err)
	}
	if _, err := database.GetSession(ctx, value.session.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("deleted get error = %v, want ErrNotFound", err)
	}
}

func TestStoreCommandIdempotencyAndBusyPrompt(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	database, value := seededStore(t)
	first := command(t, "cmd_"+strings.Repeat("e", 32), value.session.ID(), "key-1", "hash-1")
	result, err := database.BeginCommand(ctx, first)
	if err != nil || result.Existing {
		t.Fatalf("begin first = %#v, %v", result, err)
	}
	retry := command(t, "cmd_"+strings.Repeat("f", 32), value.session.ID(), "key-1", "hash-1")
	result, err = database.BeginCommand(ctx, retry)
	if err != nil || !result.Existing || result.Command.ID() != first.ID() {
		t.Fatalf("retry = %#v, %v", result, err)
	}
	mismatch := command(t, "cmd_"+strings.Repeat("1", 32), value.session.ID(), "key-1", "hash-2")
	if _, err := database.BeginCommand(ctx, mismatch); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("mismatch error = %v, want ErrConflict", err)
	}
	second := command(t, "cmd_"+strings.Repeat("2", 32), value.session.ID(), "key-2", "hash-2")
	if _, err := database.BeginCommand(ctx, second); !errors.Is(err, domain.ErrBusy) {
		t.Fatalf("second prompt error = %v, want ErrBusy", err)
	}
}

func TestStoreCanonicalizesToolUpdateEvents(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	for _, payload := range []map[string]string{
		{"id": "tool-1", "title": "shell", "status": "pending"},
		{"id": "tool-1", "status": "completed"},
	} {
		if _, _, err := database.AppendEvent(context.Background(), value.session.ID(), session.EventTool, raw(t, payload)); err != nil {
			t.Fatalf("append tool event: %v", err)
		}
	}
	events, truncated, err := database.EventsAfter(context.Background(), value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	var payload map[string]string
	if err := json.Unmarshal(events[1].Payload, &payload); err != nil {
		t.Fatalf("decode canonical event: %v", err)
	}
	if payload["title"] != "shell" || payload["status"] != "completed" {
		t.Fatalf("canonical payload = %#v", payload)
	}
}

func TestStoreSerializesConcurrentEventAppends(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	const appenders = 4
	var group sync.WaitGroup
	errors := make(chan error, appenders)
	for index := range appenders {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			payload, err := json.Marshal(map[string]string{
				"id":      fmt.Sprintf("m%d", index),
				"role":    "agent",
				"content": "chunk",
			})
			if err != nil {
				errors <- err
				return
			}
			_, _, err = database.AppendEvent(context.Background(), value.session.ID(), session.EventMessage, payload)
			errors <- err
		}(index)
	}
	group.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatalf("concurrent append: %v", err)
		}
	}
	events, truncated, err := database.EventsAfter(context.Background(), value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	if len(events) != appenders {
		t.Fatalf("event count = %d, want %d", len(events), appenders)
	}
	for index, event := range events {
		if event.Revision != uint64(index+1) {
			t.Fatalf("event %d revision = %d", index, event.Revision)
		}
	}
}

type seeded struct {
	now       time.Time
	workspace domain.Workspace
	runtime   domain.Runtime
	session   domain.Session
}

func seededStore(t *testing.T) (*store.Store, seeded) {
	t.Helper()

	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	workspace, err := domain.NewWorkspace(idWorkspace(t, "a"), "/work/project", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	runtime, err := domain.NewRuntime(idRuntime(t), "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	acpID, err := domain.ParseACPSessionID("fake-1")
	if err != nil {
		t.Fatalf("ACP ID: %v", err)
	}
	value, err := domain.NewSession(idSession(t), workspace.ID(), runtime.ID(), acpID, domain.SessionStatusCreating, 0, now, now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := database.CreateWorkspace(context.Background(), workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	if err := database.CreateRuntime(context.Background(), runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	if err := database.CreateSession(context.Background(), value, session.EmptyProjection()); err != nil {
		t.Fatalf("create session: %v", err)
	}
	return database, seeded{now: now, workspace: workspace, runtime: runtime, session: value}
}

func command(t *testing.T, rawID string, sessionID domain.SessionID, key, hash string) domain.Command {
	t.Helper()
	id, err := domain.ParseCommandID(rawID)
	if err != nil {
		t.Fatalf("command ID: %v", err)
	}
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	value, err := domain.NewCommand(id, sessionID, domain.CommandKindPrompt, domain.CommandStatusDispatching, key, hash, now, now)
	if err != nil {
		t.Fatalf("command: %v", err)
	}
	return value
}

func idWorkspace(t *testing.T, token string) domain.WorkspaceID {
	t.Helper()
	id, err := domain.ParseWorkspaceID("ws_" + strings.Repeat(token, 32))
	if err != nil {
		t.Fatalf("workspace ID: %v", err)
	}
	return id
}

func idRuntime(t *testing.T) domain.RuntimeID {
	t.Helper()
	id, err := domain.ParseRuntimeID("rt_" + strings.Repeat("c", 32))
	if err != nil {
		t.Fatalf("runtime ID: %v", err)
	}
	return id
}

func idSession(t *testing.T) domain.SessionID {
	t.Helper()
	id, err := domain.ParseSessionID("ses_" + strings.Repeat("d", 32))
	if err != nil {
		t.Fatalf("session ID: %v", err)
	}
	return id
}

func raw(t *testing.T, value any) json.RawMessage {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return encoded
}
