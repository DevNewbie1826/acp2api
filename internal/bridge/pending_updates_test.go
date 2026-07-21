package bridge

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/store"
)

// TestFlushPendingUpdatesFIFO verifies that buffered updates are replayed in
// FIFO order, preserving ACP arrival order.
func TestFlushPendingUpdatesFIFO(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusIdle)
	runtime := &liveRuntime{value: seedRuntimeValue(t, value.RuntimeID(), now)}
	ctx := context.Background()

	updateA := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"msg-a","content":{"type":"text","text":"A"}}`)
	updateB := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"msg-b","content":{"type":"text","text":"B"}}`)
	if !manager.bufferPendingUpdate(value.RuntimeID(), value.ACPSessionID(), updateA) {
		t.Fatal("buffer A failed")
	}
	if !manager.bufferPendingUpdate(value.RuntimeID(), value.ACPSessionID(), updateB) {
		t.Fatal("buffer B failed")
	}

	manager.flushPendingUpdates(runtime, value)

	assertOrderedContents(t, database, ctx, value.ID(), "A", "B")
}

// TestFlushPendingUpdatesBlocksConcurrentDirect verifies that a concurrent
// direct update blocks on the delivery lock until the buffered replay
// completes, so the older buffered update is never reordered after a newer one.
func TestFlushPendingUpdatesBlocksConcurrentDirect(t *testing.T) {
	t.Parallel()
	manager, database, now := newTestManager(t)
	value := seedSession(t, database, now, domain.SessionStatusIdle)
	runtime := &liveRuntime{value: seedRuntimeValue(t, value.RuntimeID(), now)}
	ctx := context.Background()

	updateA := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"msg-a","content":{"type":"text","text":"A"}}`)
	if !manager.bufferPendingUpdate(value.RuntimeID(), value.ACPSessionID(), updateA) {
		t.Fatal("buffer A failed")
	}

	// Mirror the production sequence (CreateSession): hold the delivery
	// lock and flush synchronously, so A is persisted before any direct
	// delivery can start. A concurrent flush goroutine would race the
	// direct delivery on sync.Mutex (not FIFO) and make the order flaky.
	e1 := manager.acquireDeliveryLock(value.ID())
	manager.flushPendingUpdatesLocked(runtime, value)

	// Direct delivery of B blocks on the delivery lock while e1 is held.
	updateB := json.RawMessage(`{"sessionUpdate":"agent_message_chunk","messageId":"msg-b","content":{"type":"text","text":"B"}}`)
	directDone := make(chan struct{})
	go func() {
		defer close(directDone)
		manager.recordMappedACPUpdate(runtime, value, updateB)
	}()

	// Wait until the direct delivery has joined the delivery-lock
	// contention (refs == 2), proving it is blocked behind e1.
	waitForRefs(t, manager, value.ID(), 2)

	manager.releaseDeliveryLock(value.ID(), e1)

	select {
	case <-directDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for direct delivery to complete")
	}

	assertOrderedContents(t, database, ctx, value.ID(), "A", "B")
}

func assertOrderedContents(t *testing.T, database *store.Store, ctx context.Context, id domain.SessionID, want ...string) {
	t.Helper()
	events, _, err := database.EventsAfter(ctx, id, 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if len(events) != len(want) {
		t.Fatalf("events = %d, want %d", len(events), len(want))
	}
	for i, expected := range want {
		if events[i].Revision != uint64(i+1) {
			t.Fatalf("event %d revision = %d, want %d", i, events[i].Revision, i+1)
		}
		var payload struct {
			Content string `json:"content"`
		}
		if err := json.Unmarshal(events[i].Payload, &payload); err != nil {
			t.Fatalf("decode event %d: %v", i, err)
		}
		if payload.Content != expected {
			t.Fatalf("event %d content = %q, want %q", i, payload.Content, expected)
		}
	}
}

// TestDeliveryLockReclamation verifies that delivery lock entries are removed
// from the map when the last holder releases, preventing unbounded growth.
func TestDeliveryLockReclamation(t *testing.T) {
	t.Parallel()
	manager, _, _ := newTestManager(t)
	id := mustSessionID(t)

	// Acquire and release — entry must be created then removed.
	entry := manager.acquireDeliveryLock(id)
	manager.deliveryMu.Lock()
	if _, ok := manager.deliveryLocks[id]; !ok {
		t.Fatal("entry not created on acquire")
	}
	if entry.refs != 1 {
		t.Fatalf("refs = %d, want 1", entry.refs)
	}
	manager.deliveryMu.Unlock()

	manager.releaseDeliveryLock(id, entry)
	manager.deliveryMu.Lock()
	if _, ok := manager.deliveryLocks[id]; ok {
		t.Fatal("entry not removed after last release")
	}
	manager.deliveryMu.Unlock()

	// A second holder waiting on the mutex increments refs before blocking.
	// While the first holder is active, the entry must remain in the map.
	e2Ch := make(chan *deliveryEntry, 1)
	releaseGate := make(chan struct{})
	secondDone := make(chan struct{})
	e1 := manager.acquireDeliveryLock(id)
	go func() {
		defer close(secondDone)
		e2 := manager.acquireDeliveryLock(id) // blocks until e1 releases
		e2Ch <- e2
		<-releaseGate // hold until main inspects the map
		manager.releaseDeliveryLock(id, e2)
	}()
	// Wait until the contender has incremented refs (proving it is blocked
	// on the mutex, not merely scheduled).
	waitForRefs(t, manager, id, 2)

	// Release the first holder; the second proceeds and hands us its entry.
	manager.releaseDeliveryLock(id, e1)
	var e2 *deliveryEntry
	select {
	case e2 = <-e2Ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second holder to acquire")
	}

	// While e2 still holds the entry, it must remain in the map with one
	// remaining reference — a broken release that deletes early would fail here.
	manager.deliveryMu.Lock()
	got, ok := manager.deliveryLocks[id]
	if !ok {
		manager.deliveryMu.Unlock()
		t.Fatal("entry removed while second holder still active")
	}
	if got != e2 {
		manager.deliveryMu.Unlock()
		t.Fatal("map entry differs from the acquired entry")
	}
	if got.refs != 1 {
		manager.deliveryMu.Unlock()
		t.Fatalf("refs = %d, want 1 while second holder active", got.refs)
	}
	manager.deliveryMu.Unlock()

	// Let the second holder release; the entry must be reclaimed.
	close(releaseGate)

	select {
	case <-secondDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second holder to release")
	}

	// After both holders release, the entry must be gone.
	manager.deliveryMu.Lock()
	if _, ok := manager.deliveryLocks[id]; ok {
		t.Fatal("entry not removed after all holders released")
	}
	manager.deliveryMu.Unlock()
}

// waitForRefs polls deliveryLocks under deliveryMu until the entry for id
// reaches want refs, failing the test if the deadline elapses first.
func waitForRefs(t *testing.T, m *Manager, id domain.SessionID, want int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		m.deliveryMu.Lock()
		entry, ok := m.deliveryLocks[id]
		refs := 0
		if ok {
			refs = entry.refs
		}
		m.deliveryMu.Unlock()
		if refs >= want {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for deliveryLocks[%v].refs >= %d (got %d)", id, want, refs)
		case <-time.After(time.Millisecond):
		}
	}
}