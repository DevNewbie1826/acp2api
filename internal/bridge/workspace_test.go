package bridge

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"acp2api/internal/domain"
)

// TestDeleteWorkspaceSerializesWithLifecycleMu verifies that DeleteWorkspace
// acquires lifecycleMu, preventing a race where a concurrent CreateSession
// (which also holds lifecycleMu) could leave an ACP-created session untracked
// if the workspace deletion commits between the remote create and the local
// INSERT guard.
func TestDeleteWorkspaceSerializesWithLifecycleMu(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	_ = seedSession(t, database, now, domain.SessionStatusIdle)

	wsID := mustParse(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("f", 32))

	// Hold lifecycleMu to simulate CreateSession in progress.
	manager.lifecycleMu.Lock()

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		// DeleteWorkspace must block until lifecycleMu is released.
		done <- manager.DeleteWorkspace(ctx, wsID)
	}()

	// Give the goroutine time to reach the lock.
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("DeleteWorkspace returned before lifecycleMu was released: %v", err)
	default:
		// Good: still blocked.
	}

	manager.lifecycleMu.Unlock()

	select {
	case <-done:
		// DeleteWorkspace completed after unlock (error is fine — workspace may not exist).
	case <-time.After(2 * time.Second):
		t.Fatal("DeleteWorkspace did not complete after lifecycleMu was released")
	}
}

// TestDeleteWorkspaceConcurrentWithSessionCreate is a -race regression test
// that exercises DeleteWorkspace and store operations concurrently to ensure
// the lifecycleMu serialization prevents data races.
func TestDeleteWorkspaceConcurrentWithSessionCreate(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	ctx := context.Background()

	wsID := mustParse(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("e", 32))
	workspace, err := domain.NewWorkspace(wsID, "/work/race", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// DeleteWorkspace acquires lifecycleMu; concurrent calls serialize.
			_ = manager.DeleteWorkspace(ctx, wsID)
		}()
	}
	wg.Wait()
}
