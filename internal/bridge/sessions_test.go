package bridge

import (
	"context"
	"strings"
	"testing"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

// TestDeleteSessionReceiptReplay verifies that a retry with the same
// idempotency key after a successful delete replays the 204 outcome from the
// receipt, even though the session and its commands are gone.
func TestDeleteSessionReceiptReplay(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusIdle)
	ctx := context.Background()

	// Simulate a prior successful delete by inserting a receipt directly.
	// (The full delete flow requires a live runtime with a real ACP client,
	// which is exercised by the httpapi integration test.)
	if _, err := database.HardDeleteSessionWithReceipt(ctx, value.ID(), "delete-key-1", 204, time.Hour); err != nil {
		t.Fatalf("seed receipt: %v", err)
	}

	// A retry with the same key must replay the 204 from the receipt.
	if err := manager.DeleteSession(ctx, value.ID(), "delete-key-1"); err != nil {
		t.Fatalf("receipt replay = %v, want nil", err)
	}
}

// TestDeleteSessionReceiptNon204 verifies that a receipt with a non-204 status
// returns a conflict error.
func TestDeleteSessionReceiptNon204(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusIdle)
	ctx := context.Background()

	// Insert a receipt with a 500 status.
	if _, err := database.HardDeleteSessionWithReceipt(ctx, value.ID(), "delete-key-2", 500, time.Hour); err != nil {
		t.Fatalf("seed receipt: %v", err)
	}

	err := manager.DeleteSession(ctx, value.ID(), "delete-key-2")
	if err == nil {
		t.Fatal("non-204 receipt must return an error")
	}
}

// TestDeleteSessionLiveFakeACP exercises the full delete path through a real
// fakeacp binary: create runtime/session, subscribe, delete, observe terminal
// event + channel EOF, then retry with the same idempotency key (receipt replay).
func TestDeleteSessionLiveFakeACP(t *testing.T) {
	t.Parallel()
	fake := buildFakeAgentBinary(t)
	manager, database, now := newTestManager(t)
	ctx := context.Background()

	// Create workspace directly in store.
	workspaceID := mustParse(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("e", 32))
	workspace, err := domain.NewWorkspace(workspaceID, t.TempDir(), now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}

	// Create a live runtime through the manager (starts the fakeacp process).
	runtime, err := manager.CreateRuntime(ctx, CreateRuntime{Command: fake})
	if err != nil {
		t.Fatalf("create runtime: %v", err)
	}

	// Create a session through the manager (performs ACP session/new).
	sess, err := manager.CreateSession(ctx, CreateSession{
		RuntimeID:   runtime.ID(),
		WorkspaceID: workspaceID,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	// Subscribe before delete to observe the terminal event.
	events, unsubscribe, err := manager.Subscribe(sess.ID())
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsubscribe()

	// Delete the session.
	if err := manager.DeleteSession(ctx, sess.ID(), "delete-live-1"); err != nil {
		t.Fatalf("delete session: %v", err)
	}

	// Observe the terminal session.deleted event.
	var gotTerminal bool
	for event := range events {
		if event.Type == session.EventSessionDeleted {
			gotTerminal = true
		}
	}
	if !gotTerminal {
		t.Fatal("did not receive terminal session.deleted event")
	}

	// Retry with the same idempotency key — must replay from the receipt.
	if err := manager.DeleteSession(ctx, sess.ID(), "delete-live-1"); err != nil {
		t.Fatalf("receipt replay after live delete: %v", err)
	}
}
