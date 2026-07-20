package bridge

import (
	"context"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/store"
)

func (m *Manager) recoverRuntimeSessions(ctx context.Context, runtime *liveRuntime) {
	sessions, err := m.store.ListSessions(ctx, store.SessionFilter{RuntimeID: ptr(runtime.value.ID())})
	if err != nil {
		m.logger.Error("list runtime sessions for recovery", "runtime_id", runtime.value.ID(), "error", err)
		return
	}
	for _, value := range sessions {
		m.recoverSession(ctx, runtime, value)
	}
}

func (m *Manager) recoverSession(ctx context.Context, runtime *liveRuntime, value domain.Session) {
	recovering, err := value.WithStatus(domain.SessionStatusRecovering, m.clock.Now())
	if err == nil {
		_ = m.store.UpdateSession(ctx, recovering)
	}
	if !runtime.value.Capabilities().LoadSession {
		m.markUnavailable(ctx, value)
		return
	}
	workspace, err := m.store.GetWorkspace(ctx, value.WorkspaceID())
	if err != nil {
		m.markUnavailable(ctx, value)
		return
	}

	m.setRecovering(value.ID(), true)
	defer m.setRecovering(value.ID(), false)
	requestCtx, cancel := acpActionContext(ctx)
	defer cancel()
	err = runtime.client.Request(requestCtx, "session/load", acp.SessionLoadParams{
		SessionID:  value.ACPSessionID().String(),
		CWD:        workspace.RootPath(),
		MCPServers: []any{},
	}, nil)
	if err != nil {
		m.markUnavailable(ctx, value)
		return
	}
	idle, err := value.WithStatus(domain.SessionStatusIdle, m.clock.Now())
	if err == nil {
		_ = m.store.UpdateSession(ctx, idle)
	}
}

func (m *Manager) markUnavailable(ctx context.Context, value domain.Session) {
	unavailable, err := value.WithStatus(domain.SessionStatusUnavailable, m.clock.Now())
	if err == nil {
		_ = m.store.UpdateSession(ctx, unavailable)
	}
}

func (m *Manager) setRecovering(id domain.SessionID, active bool) {
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	if active {
		m.recovering[id] = struct{}{}
		return
	}
	delete(m.recovering, id)
}

func (m *Manager) isRecovering(id domain.SessionID) bool {
	m.recoveryMu.RLock()
	defer m.recoveryMu.RUnlock()
	_, active := m.recovering[id]
	return active
}

func ptr(value domain.RuntimeID) *domain.RuntimeID {
	return &value
}
