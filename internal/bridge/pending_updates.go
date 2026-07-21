package bridge

import (
	"context"
	"encoding/json"

	"acp2api/internal/domain"
)

const (
	maxPendingSessionIDs = 64
	maxPendingUpdates    = 32
	maxPendingBytes      = 2 << 20
	maxPendingTotalBytes = 8 << 20
)

// acquireDeliveryLock increments the ref count on the per-session delivery
// entry and locks it. Callers MUST call releaseDeliveryLock when done. The
// entry is removed from the map when the last holder releases it, preventing
// unbounded growth.
func (m *Manager) acquireDeliveryLock(id domain.SessionID) *deliveryEntry {
	m.deliveryMu.Lock()
	entry, ok := m.deliveryLocks[id]
	if !ok {
		entry = &deliveryEntry{}
		m.deliveryLocks[id] = entry
	}
	entry.refs++
	m.deliveryMu.Unlock()
	entry.mu.Lock()
	return entry
}

// releaseDeliveryLock unlocks the entry and removes it from the map when the
// ref count drops to zero.
func (m *Manager) releaseDeliveryLock(id domain.SessionID, entry *deliveryEntry) {
	entry.mu.Unlock()
	m.deliveryMu.Lock()
	entry.refs--
	if entry.refs == 0 {
		delete(m.deliveryLocks, id)
	}
	m.deliveryMu.Unlock()
}

func (m *Manager) bufferPendingUpdate(runtimeID domain.RuntimeID, acpSessionID domain.ACPSessionID, update json.RawMessage) bool {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	bySession := m.pending[runtimeID]
	if bySession == nil {
		bySession = make(map[domain.ACPSessionID][]json.RawMessage)
		m.pending[runtimeID] = bySession
	}
	updates, known := bySession[acpSessionID]
	if !known && len(bySession) >= maxPendingSessionIDs {
		return false
	}
	if len(updates) >= maxPendingUpdates {
		return false
	}
	if m.pendingBytes[runtimeID]+len(update) > maxPendingBytes || m.pendingTotal+len(update) > maxPendingTotalBytes {
		return false
	}
	bySession[acpSessionID] = append(updates, append(json.RawMessage(nil), update...))
	m.pendingBytes[runtimeID] += len(update)
	m.pendingTotal += len(update)
	return true
}

func (m *Manager) flushPendingIfMapped(ctx context.Context, runtime *liveRuntime, acpSessionID domain.ACPSessionID) {
	value, err := m.store.FindSessionByACP(ctx, runtime.value.ID(), acpSessionID)
	if err != nil {
		return
	}
	m.flushPendingUpdates(runtime, value)
}

// flushPendingUpdates drains the buffered updates for a session and replays
// them while holding the session delivery lock, so a concurrent direct ACP
// delivery cannot interleave a newer update before an older buffered one.
// The caller MUST NOT already hold the delivery lock; this function acquires
// it internally around both the drain and the replay.
func (m *Manager) flushPendingUpdates(runtime *liveRuntime, value domain.Session) {
	entry := m.acquireDeliveryLock(value.ID())
	defer m.releaseDeliveryLock(value.ID(), entry)
	m.flushPendingUpdatesLocked(runtime, value)
}

// flushPendingUpdatesLocked drains and replays buffered updates. Callers MUST
// hold the session delivery lock.
func (m *Manager) flushPendingUpdatesLocked(runtime *liveRuntime, value domain.Session) {
	m.pendingMu.Lock()
	updates := m.pending[runtime.value.ID()][value.ACPSessionID()]
	for _, update := range updates {
		m.pendingBytes[runtime.value.ID()] -= len(update)
		m.pendingTotal -= len(update)
	}
	delete(m.pending[runtime.value.ID()], value.ACPSessionID())
	if len(m.pending[runtime.value.ID()]) == 0 {
		delete(m.pending, runtime.value.ID())
		delete(m.pendingBytes, runtime.value.ID())
	}
	m.pendingMu.Unlock()

	for _, update := range updates {
		m.recordMappedACPUpdateLocked(runtime, value, update)
	}
}

func (m *Manager) clearPendingUpdates(runtimeID domain.RuntimeID) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	m.pendingTotal -= m.pendingBytes[runtimeID]
	delete(m.pendingBytes, runtimeID)
	delete(m.pending, runtimeID)
}
