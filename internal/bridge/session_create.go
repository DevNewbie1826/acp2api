package bridge

import (
	"context"
	"fmt"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) CreateSession(ctx context.Context, input CreateSession) (domain.Session, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	workspace, err := m.store.GetWorkspace(ctx, input.WorkspaceID)
	if err != nil {
		return domain.Session{}, err
	}
	runtime, err := m.liveRuntime(input.RuntimeID)
	if err != nil {
		return domain.Session{}, err
	}
	var created acp.SessionNewResult
	requestCtx, cancel := acpActionContext(ctx)
	defer cancel()
	if err := runtime.client.Request(requestCtx, "session/new", acp.SessionNewParams{
		CWD:        workspace.RootPath(),
		MCPServers: []any{},
	}, &created); err != nil {
		return domain.Session{}, err
	}
	acpSessionID, err := domain.ParseACPSessionID(created.SessionID)
	if err != nil {
		return domain.Session{}, fmt.Errorf("agent returned invalid session ID: %w", err)
	}
	id, err := domain.NewSessionID()
	if err != nil {
		return domain.Session{}, fmt.Errorf("create session ID: %w", err)
	}
	now := m.clock.Now()
	value, err := domain.NewSession(
		id,
		workspace.ID(),
		runtime.value.ID(),
		acpSessionID,
		domain.SessionStatusIdle,
		0,
		now,
		now,
	)
	if err != nil {
		return domain.Session{}, err
	}
	projection := session.EmptyProjection()
	projection.Status = domain.SessionStatusIdle.String()
	// Acquire the delivery lock BEFORE the store makes the ACP→session mapping
	// visible, so any buffered updates flushed below (or concurrent direct
	// deliveries) cannot publish a newer event before the mapping is committed.
	entry := m.acquireDeliveryLock(id)
	defer m.releaseDeliveryLock(id, entry)
	if err := m.store.CreateSession(ctx, value, projection); err != nil {
		return domain.Session{}, err
	}
	m.flushPendingUpdatesLocked(runtime, value)
	return value, nil
}
