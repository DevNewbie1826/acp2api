package bridge

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

// adjustableClock is a test clock whose time can be advanced.
type adjustableClock struct {
	now time.Time
}

func (c *adjustableClock) Now() time.Time { return c.now }

// TestRunCompactionUsesPurgeRowsForVacuumGate verifies that runCompaction
// counts purge.Rows (aggregate database rows removed) toward the vacuum
// threshold, not just entity counts. A single purged session with many events
// must cross the 1000-row gate even though it's only 1 entity.
func TestRunCompactionUsesPurgeRowsForVacuumGate(t *testing.T) {
	t.Parallel()

	clk := &adjustableClock{now: time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)}
	database, err := store.Open(context.Background(), ":memory:", clk)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	ctx := context.Background()

	// Create workspace + runtime + session with many events.
	wsID := mustParse(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("a", 32))
	workspace, err := domain.NewWorkspace(wsID, "/work", clk.now, clk.now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	rtID := mustParse(t, domain.ParseRuntimeID, "rt_"+strings.Repeat("b", 32))
	runtime, err := domain.NewRuntime(rtID, "fakeacp", nil, domain.RuntimeStatusReady, 0, clk.now, clk.now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	sesID := mustParse(t, domain.ParseSessionID, "ses_"+strings.Repeat("c", 32))
	acpID := mustParse(t, domain.ParseACPSessionID, "acp_"+strings.Repeat("d", 32))
	ses, err := domain.NewSession(sesID, wsID, rtID, acpID, domain.SessionStatusIdle, 0, clk.now, clk.now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := database.CreateSession(ctx, ses, session.EmptyProjection()); err != nil {
		t.Fatalf("create session: %v", err)
	}

	// Append 1001 events so the session cascade exceeds the 1000-row vacuum gate.
	for i := range 1001 {
		payload, err := session.EncodePayload(map[string]string{"id": "m", "role": "user", "content": "x"})
		if err != nil {
			t.Fatalf("encode payload: %v", err)
		}
		if _, _, err := database.AppendEvent(ctx, sesID, session.EventMessage, payload); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}

	// Soft-delete the session (tombstone it).
	if _, err := database.TombstoneSession(ctx, sesID, nil); err != nil {
		t.Fatalf("tombstone: %v", err)
	}

	// Advance clock past DeletedMaxAge so purge picks it up.
	clk.now = clk.now.Add(200 * time.Hour)

	// Run compaction with a config that will purge the session.
	manager := NewManager(database, clk, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)

	// Observe the vacuum call through the test seam.
	var vacuumCalled atomic.Bool
	manager.vacuumHook = func() { vacuumCalled.Store(true) }

	config := CompactionConfig{
		Interval:      time.Minute,
		EventRetain:   200,
		CommandMaxAge: 24 * time.Hour,
		DeletedMaxAge: 168 * time.Hour,
	}
	manager.runCompaction(ctx, config)

	// The purge removed >1000 rows, so vacuum must have been triggered.
	if !vacuumCalled.Load() {
		t.Fatal("vacuum was not called despite purge.Rows exceeding 1000")
	}

	// Prove the session row was physically removed: creating a new session
	// with the same (runtime_id, acp_session_id) tuple must succeed, which
	// is impossible while the tombstoned row still occupies the UNIQUE slot.
	freshID := mustParse(t, domain.ParseSessionID, "ses_"+strings.Repeat("e", 32))
	fresh, err := domain.NewSession(freshID, wsID, rtID, acpID, domain.SessionStatusIdle, 0, clk.now, clk.now)
	if err != nil {
		t.Fatalf("fresh session: %v", err)
	}
	if err := database.CreateSession(ctx, fresh, session.EmptyProjection()); err != nil {
		t.Fatalf("session with same runtime/acp tuple should succeed after physical purge: %v", err)
	}
}

// TestRunCompactionPrunesExpiredReceipts verifies that runCompaction invokes
// PruneDeleteReceipts, removing expired receipts that would otherwise linger
// indefinitely if no further DELETE requests arrive.
func TestRunCompactionPrunesExpiredReceipts(t *testing.T) {
	t.Parallel()

	clk := &adjustableClock{now: time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)}
	database, err := store.Open(context.Background(), ":memory:", clk)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	ctx := context.Background()

	// Seed a workspace, runtime, and session so we can create a receipt.
	wsID := mustParse(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("a", 32))
	workspace, err := domain.NewWorkspace(wsID, "/work", clk.now, clk.now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	rtID := mustParse(t, domain.ParseRuntimeID, "rt_"+strings.Repeat("b", 32))
	runtime, err := domain.NewRuntime(rtID, "fakeacp", nil, domain.RuntimeStatusReady, 0, clk.now, clk.now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	sesID := mustParse(t, domain.ParseSessionID, "ses_"+strings.Repeat("c", 32))
	acpID := mustParse(t, domain.ParseACPSessionID, "acp_"+strings.Repeat("d", 32))
	ses, err := domain.NewSession(sesID, wsID, rtID, acpID, domain.SessionStatusIdle, 0, clk.now, clk.now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := database.CreateSession(ctx, ses, session.EmptyProjection()); err != nil {
		t.Fatalf("create session: %v", err)
	}

	// Create a receipt with a short TTL.
	if _, err := database.HardDeleteSessionWithReceipt(ctx, sesID, "key-1", 204, time.Hour); err != nil {
		t.Fatalf("hard delete with receipt: %v", err)
	}

	// Receipt is still valid now.
	if _, err := database.GetDeleteReceipt(ctx, sesID, "key-1"); err != nil {
		t.Fatalf("receipt should exist before expiry: %v", err)
	}

	// Advance clock past the receipt TTL.
	clk.now = clk.now.Add(2 * time.Hour)

	// Run compaction — it must prune the expired receipt.
	manager := NewManager(database, clk, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)

	config := CompactionConfig{
		Interval:      time.Minute,
		EventRetain:   200,
		CommandMaxAge: 24 * time.Hour,
		DeletedMaxAge: 168 * time.Hour,
	}
	manager.runCompaction(ctx, config)

	// Prove the receipt row was physically removed: recreate the session
	// with the same ID, then issue another hard-delete with the same
	// idempotency key. The PRIMARY KEY(session_id, idempotency_key)
	// constraint makes this fail unless the stale receipt was pruned.
	recreated, err := domain.NewSession(sesID, wsID, rtID, acpID, domain.SessionStatusIdle, 0, clk.now, clk.now)
	if err != nil {
		t.Fatalf("recreate session: %v", err)
	}
	if err := database.CreateSession(ctx, recreated, session.EmptyProjection()); err != nil {
		t.Fatalf("recreate session after hard delete: %v", err)
	}
	if _, err := database.HardDeleteSessionWithReceipt(ctx, sesID, "key-1", 204, time.Hour); err != nil {
		t.Fatalf("receipt with same key should succeed after pruning: %v", err)
	}
}
