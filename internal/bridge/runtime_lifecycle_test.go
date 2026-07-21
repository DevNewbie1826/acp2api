package bridge

import (
	"context"
	"testing"

	"acp2api/internal/domain"
)

// TestRestartStoppedRuntimeDoesNotPanic reproduces the nil-client panic: a
// runtime that exited is retained as a liveRuntime sentinel with a nil client.
// Restarting it while a session is still active must not dereference the nil
// transport in cancelRuntimeSessions.
func TestRestartStoppedRuntimeDoesNotPanic(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusActive)
	runtimeID := value.RuntimeID()

	// Install a stopped sentinel: valid runtime value, nil client/command.
	stopped, err := domain.NewRuntime(runtimeID, "fakeacp", nil, domain.RuntimeStatusStopped, 1, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	manager.replaceRuntime(runtimeID, &liveRuntime{value: stopped})

	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("RestartRuntime panicked on stopped runtime: %v", recovered)
		}
	}()
	// startRuntime will fail (no real binary); the assertion is that the nil
	// client guard prevents a panic before that point.
	_, _ = manager.RestartRuntime(context.Background(), runtimeID)
}

// TestCancelRuntimeSessionsNilClientSkips verifies the guard directly: a
// runtime with a nil client returns without touching the transport.
func TestCancelRuntimeSessionsNilClientSkips(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusActive)

	sentinel, err := domain.NewRuntime(value.RuntimeID(), "fakeacp", nil, domain.RuntimeStatusStopped, 1, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("cancelRuntimeSessions panicked: %v", recovered)
		}
	}()
	manager.cancelRuntimeSessions(context.Background(), &liveRuntime{value: sentinel})
}

// TestFailRuntimeSessionsDiscardsStaleSource verifies that delayed cleanup from
// an old runtime does not stop or remove its replacement after a restart.
func TestFailRuntimeSessionsDiscardsStaleSource(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusIdle)
	runtimeID := value.RuntimeID()

	// The replacement currently in the map.
	replacement := &liveRuntime{value: seedRuntimeValue(t, runtimeID, now)}
	manager.replaceRuntime(runtimeID, replacement)

	// A stale source from a prior generation, no longer the map entry.
	staleValue, err := domain.NewRuntime(runtimeID, "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	stale := &liveRuntime{value: staleValue}

	manager.failRuntimeSessions(stale)

	manager.mu.RLock()
	current := manager.runtimes[runtimeID]
	manager.mu.RUnlock()
	if current != replacement {
		t.Fatal("stale cleanup must not remove the replacement runtime")
	}
}

// TestFailRuntimeSessionsRetainsMapEntry verifies that failRuntimeSessions does
// NOT remove the runtime from the map. The map entry must remain so watchRuntime
// can observe client.Done(), persist the stopped sentinel, and allow
// RestartRuntime to find and restart it.
func TestFailRuntimeSessionsRetainsMapEntry(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusIdle)
	runtimeID := value.RuntimeID()

	// Install a live runtime with a nil client (simulates a runtime that
	// started but whose transport is already gone).
	rt := &liveRuntime{value: seedRuntimeValue(t, runtimeID, now)}
	manager.replaceRuntime(runtimeID, rt)

	// failRuntimeSessions must mark sessions unavailable and stop the runtime,
	// but must NOT remove the map entry.
	manager.failRuntimeSessions(rt)

	manager.mu.RLock()
	current := manager.runtimes[runtimeID]
	manager.mu.RUnlock()
	if current == nil {
		t.Fatal("failRuntimeSessions removed the runtime from the map; watchRuntime cannot persist the stopped sentinel")
	}
	// The entry must still be the same runtime (not a replacement).
	if current != rt {
		t.Fatal("failRuntimeSessions replaced the runtime entry unexpectedly")
	}
}
