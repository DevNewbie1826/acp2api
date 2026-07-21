package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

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
