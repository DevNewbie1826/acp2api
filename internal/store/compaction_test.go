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

func TestHardDeleteSessionRemovesAllChildren(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	for i := range 5 {
		if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"status": "running", "n": i})); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}
	cmd := command(t, "cmd_"+strings.Repeat("a", 32), seed.session.ID(), "key-1", "hash-1")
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
		if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"status": "running", "n": i})); err != nil {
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

	// Cursor at the last compacted revision replays the retained window
	// contiguously and must NOT be flagged truncated.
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

// TestEventsAfterFlagsStaleCursorAfterCompaction pins the cross-boundary replay
// fix: a cursor below the retained window (e.g. 0, the SSE reconnect cursor)
// must be reported truncated so the consumer falls back to a snapshot instead of
// silently applying a discontinuous event stream.
func TestEventsAfterFlagsStaleCursorAfterCompaction(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	for i := range 10 {
		if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"status": "running", "n": i})); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}
	if _, err := database.CompactEvents(ctx, 3); err != nil {
		t.Fatalf("compact: %v", err)
	}

	// Cursor 0 skips revisions 1-7; the first retained event is revision 8.
	events, truncated, err := database.EventsAfter(ctx, seed.session.ID(), 0)
	if err != nil {
		t.Fatalf("events after cursor 0: %v", err)
	}
	if !truncated {
		t.Error("stale cursor 0 must be flagged truncated after compaction")
	}
	if len(events) != 0 {
		t.Errorf("truncated replay should return no events, got %d", len(events))
	}
}

func TestPruneCommandsRemovesOldTerminal(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	cmd := command(t, "cmd_"+strings.Repeat("b", 32), seed.session.ID(), "key-2", "hash-2")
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

// TestPurgeDeletedCascadesSoftDeletedSession exercises the session-selection and
// child-cascade path of PurgeDeleted, which the entity test above never covers.
func TestPurgeDeletedCascadesSoftDeletedSession(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"status": "running"})); err != nil {
		t.Fatalf("append event: %v", err)
	}
	cmd := command(t, "cmd_"+strings.Repeat("c", 32), seed.session.ID(), "key-3", "hash-3")
	if _, err := database.BeginCommand(ctx, cmd); err != nil {
		t.Fatalf("begin command: %v", err)
	}
	commandID := cmd.ID()
	if _, err := database.TombstoneSession(ctx, seed.session.ID(), &commandID); err != nil {
		t.Fatalf("tombstone session: %v", err)
	}

	result, err := database.PurgeDeleted(ctx, -time.Second)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if result.Sessions != 1 {
		t.Errorf("sessions purged = %d, want 1", result.Sessions)
	}
	// events(2: running + session.deleted) + projection(1) + command(1) +
	// tombstone(1) + session(1)
	if result.Rows != 6 {
		t.Errorf("rows purged = %d, want 6", result.Rows)
	}
	if _, err := database.GetSession(ctx, seed.session.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("session after purge = %v, want not found", err)
	}
	if _, err := database.GetCommand(ctx, commandID); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("command after purge = %v, want not found", err)
	}
}

// TestPurgeDeletedRowsCrossVacuumGate proves the aggregate Rows accounting counts
// child events, so a single purged session with a large event cascade crosses the
// 1000-row vacuum threshold that the old per-entity count missed.
func TestPurgeDeletedRowsCrossVacuumGate(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	const eventCount = 1001
	for i := range eventCount {
		if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventTurn, raw(t, map[string]any{"status": "running", "n": i})); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}
	deleteCmd := command(t, "cmd_"+strings.Repeat("e", 32), seed.session.ID(), "key-5", "hash-5")
	if _, err := database.BeginCommand(ctx, deleteCmd); err != nil {
		t.Fatalf("begin command: %v", err)
	}
	commandID := deleteCmd.ID()
	if _, err := database.TombstoneSession(ctx, seed.session.ID(), &commandID); err != nil {
		t.Fatalf("tombstone session: %v", err)
	}

	result, err := database.PurgeDeleted(ctx, -time.Second)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if result.Sessions != 1 {
		t.Fatalf("sessions purged = %d, want 1", result.Sessions)
	}
	if result.Rows <= 1000 {
		t.Errorf("rows purged = %d, want > 1000 to cross the vacuum gate", result.Rows)
	}
}
