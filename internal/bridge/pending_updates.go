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

func (m *Manager) flushPendingIfMapped(ctx context.Context, runtimeID domain.RuntimeID, acpSessionID domain.ACPSessionID) {
	value, err := m.store.FindSessionByACP(ctx, runtimeID, acpSessionID)
	if err != nil {
		return
	}
	m.flushPendingUpdates(runtimeID, value)
}

func (m *Manager) flushPendingUpdates(runtimeID domain.RuntimeID, value domain.Session) {
	m.pendingMu.Lock()
	updates := m.pending[runtimeID][value.ACPSessionID()]
	for _, update := range updates {
		m.pendingBytes[runtimeID] -= len(update)
		m.pendingTotal -= len(update)
	}
	delete(m.pending[runtimeID], value.ACPSessionID())
	if len(m.pending[runtimeID]) == 0 {
		delete(m.pending, runtimeID)
		delete(m.pendingBytes, runtimeID)
	}
	m.pendingMu.Unlock()

	for _, update := range updates {
		m.recordMappedACPUpdate(runtimeID, value, update)
	}
}

func (m *Manager) clearPendingUpdates(runtimeID domain.RuntimeID) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	m.pendingTotal -= m.pendingBytes[runtimeID]
	delete(m.pendingBytes, runtimeID)
	delete(m.pending, runtimeID)
}
