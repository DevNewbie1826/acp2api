package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func repeat(s string, n int) string { return strings.Repeat(s, n) }

func TestHardDeleteSessionRemovesAllChildren(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	for i := range 5 {
		if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"n": i})); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}
	cmd := command(t, "cmd_"+repeat("a", 32), seed.session.ID(), "key-1", "hash-1")
	if _, err := database.BeginCommand(ctx, cmd); err != nil {
		t.Fatalf("begin command: %v", err)
	}

	eventsDeleted, err := database.HardDeleteSession(ctx, seed.session.ID())
	if err != nil {
		t.Fatalf("hard delete: %v", err)
	}
	if eventsDeleted != 5 {
		t.Errorf("events deleted = %d, want 5", eventsDeleted)
	}
	if _, err := database.GetSession(ctx, seed.session.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("expected not found after hard delete, got: %v", err)
	}
	if _, err := database.Projection(ctx, seed.session.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("expected projection not found, got: %v", err)
	}
}

func TestCompactEventsKeepsRecentWindow(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	for i := range 10 {
		if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"n": i})); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}

	deleted, err := database.CompactEvents(ctx, 3)
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if deleted != 7 {
		t.Errorf("deleted = %d, want 7", deleted)
	}

	events, truncated, err := database.EventsAfter(ctx, seed.session.ID(), 7)
	if err != nil {
		t.Fatalf("events after: %v", err)
	}
	if truncated {
		t.Error("unexpected truncation")
	}
	if len(events) != 3 {
		t.Errorf("remaining events = %d, want 3", len(events))
	}
}

func TestPruneCommandsRemovesOldTerminal(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	cmd := command(t, "cmd_"+repeat("b", 32), seed.session.ID(), "key-2", "hash-2")
	if _, err := database.BeginCommand(ctx, cmd); err != nil {
		t.Fatalf("begin command: %v", err)
	}
	done, err := cmd.WithStatus(domain.CommandStatusSucceeded, seed.now)
	if err != nil {
		t.Fatalf("with status: %v", err)
	}
	if err := database.UpdateCommand(ctx, done, 200, nil); err != nil {
		t.Fatalf("update command: %v", err)
	}

	deleted, err := database.PruneCommands(ctx, -time.Second)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if deleted != 1 {
		t.Errorf("deleted = %d, want 1", deleted)
	}
}

func TestPurgeDeletedRemovesSoftDeletedEntities(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	ctx := context.Background()

	workspace, err := domain.NewWorkspace(idWorkspace(t, "a"), "/work/purge", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	runtime, err := domain.NewRuntime(idRuntime(t), "fakeacp", nil, domain.RuntimeStatusStopped, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}

	if err := database.DeleteWorkspace(ctx, workspace.ID()); err != nil {
		t.Fatalf("delete workspace: %v", err)
	}
	if err := database.DeleteRuntime(ctx, runtime.ID()); err != nil {
		t.Fatalf("delete runtime: %v", err)
	}

	result, err := database.PurgeDeleted(ctx, -time.Second)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if result.Workspaces != 1 {
		t.Errorf("workspaces purged = %d, want 1", result.Workspaces)
	}
	if result.Runtimes != 1 {
		t.Errorf("runtimes purged = %d, want 1", result.Runtimes)
	}
}
