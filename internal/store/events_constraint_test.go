package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func TestEventRevisionConstraintAndTypedNotFound(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := Open(ctx, ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	workspaceID := mustWorkspaceID(t, "ws_"+strings.Repeat("a", 32))
	runtimeID := mustRuntimeID(t, "rt_"+strings.Repeat("b", 32))
	sessionID := mustSessionID(t, "ses_"+strings.Repeat("c", 32))
	acpSessionID := mustACPSessionID(t, "acp-session")
	workspace, err := domain.NewWorkspace(workspaceID, "/tmp", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	runtime, err := domain.NewRuntime(runtimeID, "/bin/true", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	value, err := domain.NewSession(sessionID, workspaceID, runtimeID, acpSessionID, domain.SessionStatusIdle, 0, now, now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	if err := database.CreateSession(ctx, value, session.EmptyProjection()); err != nil {
		t.Fatalf("create session: %v", err)
	}

	payload, err := json.Marshal(map[string]string{"status": "running"})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, sessionID, session.EventTurn, payload); err != nil {
		t.Fatalf("first event append: %v", err)
	}
	if _, err := database.db.ExecContext(ctx, `
INSERT INTO session_events(session_id, revision, type, payload_json, created_at)
VALUES (?, ?, ?, ?, ?)`, sessionID.String(), 1, session.EventTurn, payload, unixMillis(now)); err == nil {
		t.Fatal("expected duplicate event revision constraint violation")
	}
	commandID, err := domain.NewCommandID()
	if err != nil {
		t.Fatalf("command ID: %v", err)
	}
	command, err := domain.NewCommand(
		commandID,
		sessionID,
		domain.CommandKindDelete,
		domain.CommandStatusDispatching,
		"delete-key",
		"delete-hash",
		now,
		now,
	)
	if err != nil {
		t.Fatalf("delete command: %v", err)
	}
	if _, err := database.BeginCommand(ctx, command); err != nil {
		t.Fatalf("begin delete command: %v", err)
	}
	if _, err := database.TombstoneSession(ctx, sessionID, &commandID); err != nil {
		t.Fatalf("tombstone session: %v", err)
	}
	storedCommand, err := database.GetCommand(ctx, commandID)
	if err != nil {
		t.Fatalf("get deletion command: %v", err)
	}
	if storedCommand.Command.Status() != domain.CommandStatusSucceeded || storedCommand.ResponseStatus != 204 {
		t.Fatalf("deletion command = %#v", storedCommand)
	}
	if _, err := database.GetSession(ctx, mustSessionID(t, "ses_"+strings.Repeat("d", 32))); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("unknown session error = %v", err)
	}
	if _, err := database.GetWorkspace(ctx, mustWorkspaceID(t, "ws_"+strings.Repeat("e", 32))); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("unknown workspace error = %v", err)
	}
}

func mustWorkspaceID(t *testing.T, raw string) domain.WorkspaceID {
	t.Helper()
	id, err := domain.ParseWorkspaceID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustRuntimeID(t *testing.T, raw string) domain.RuntimeID {
	t.Helper()
	id, err := domain.ParseRuntimeID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustSessionID(t *testing.T, raw string) domain.SessionID {
	t.Helper()
	id, err := domain.ParseSessionID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustACPSessionID(t *testing.T, raw string) domain.ACPSessionID {
	t.Helper()
	id, err := domain.ParseACPSessionID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
