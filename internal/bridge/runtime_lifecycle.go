package bridge

import (
	"context"
	"fmt"
	"time"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func (m *Manager) RestartRuntime(ctx context.Context, id domain.RuntimeID) (domain.Runtime, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	m.mu.RLock()
	current := m.runtimes[id]
	m.mu.RUnlock()
	if current == nil {
		return domain.Runtime{}, fmt.Errorf("%w: runtime %s is not live", domain.ErrNotFound, id)
	}
	restarting, err := current.value.WithStatus(domain.RuntimeStatusRestarting, m.clock.Now())
	if err != nil {
		return domain.Runtime{}, err
	}
	if err := m.store.UpdateRuntime(ctx, restarting); err != nil {
		return domain.Runtime{}, err
	}
	m.publishRuntimeStatus(ctx, id, "runtime_restarting")
	m.cancelRuntimeSessions(ctx, current)
	m.replaceRuntime(id, &liveRuntime{value: restarting})
	m.stopRuntime(current)

	next, err := restarting.WithGeneration(restarting.Generation()+1, m.clock.Now())
	if err != nil {
		return domain.Runtime{}, err
	}
	started, err := m.startRuntime(ctx, next)
	if err != nil {
		failed, updateErr := next.WithStatus(domain.RuntimeStatusFailed, m.clock.Now())
		if updateErr == nil {
			durable, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if persistErr := m.store.UpdateRuntime(durable, failed); persistErr != nil {
				m.logger.Error("persist failed runtime", "runtime_id", id, "error", persistErr)
				return domain.Runtime{}, err
			}
			m.replaceRuntime(id, &liveRuntime{value: failed})
		}
		recoveryCtx, recoveryCancel := context.WithTimeout(context.Background(), 5*time.Second)
		m.markRuntimeSessionsUnavailable(recoveryCtx, id)
		m.publishRuntimeStatus(recoveryCtx, id, "runtime_failed")
		recoveryCancel()
		return domain.Runtime{}, err
	}
	m.recoverRuntimeSessions(ctx, started)
	m.publishRuntimeStatus(ctx, id, "runtime_ready")
	return started.value, nil
}

func (m *Manager) markRuntimeSessionsUnavailable(ctx context.Context, runtimeID domain.RuntimeID) {
	sessions, err := m.store.ListSessions(ctx, store.SessionFilter{RuntimeID: &runtimeID})
	if err != nil {
		m.logger.Error("list sessions for failed runtime", "runtime_id", runtimeID, "error", err)
		return
	}
	for _, value := range sessions {
		m.markUnavailable(ctx, value)
	}
}

func (m *Manager) publishRuntimeStatus(ctx context.Context, runtimeID domain.RuntimeID, status string) {
	sessions, err := m.store.ListSessions(ctx, store.SessionFilter{RuntimeID: &runtimeID})
	if err != nil {
		m.logger.Error("list sessions for runtime event", "runtime_id", runtimeID, "error", err)
		return
	}
	for _, value := range sessions {
		if _, err := m.appendStatus(ctx, value.ID(), session.EventRuntime, status); err != nil {
			m.logger.Warn("record runtime event", "runtime_id", runtimeID, "session_id", value.ID(), "error", err)
		}
	}
}

func (m *Manager) DeleteRuntime(ctx context.Context, id domain.RuntimeID) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	sessions, err := m.store.ListSessions(ctx, store.SessionFilter{RuntimeID: &id})
	if err != nil {
		return err
	}
	if len(sessions) > 0 {
		return fmt.Errorf("%w: runtime has active sessions", domain.ErrConflict)
	}
	m.mu.RLock()
	current := m.runtimes[id]
	m.mu.RUnlock()
	if current != nil {
		m.stopRuntime(current)
		m.removeRuntime(id, current)
	}
	return m.store.DeleteRuntime(ctx, id)
}

func (m *Manager) cancelRuntimeSessions(ctx context.Context, runtime *liveRuntime) {
	if runtime.client == nil {
		return
	}
	runtimeID := runtime.value.ID()
	sessions, err := m.store.ListSessions(ctx, store.SessionFilter{RuntimeID: &runtimeID})
	if err != nil {
		m.logger.Error("list sessions for runtime cancellation", "runtime_id", runtime.value.ID(), "error", err)
		return
	}
	for _, value := range sessions {
		if value.Status() != domain.SessionStatusActive {
			continue
		}
		requestCtx, cancel := acpActionContext(ctx)
		err := runtime.client.Notify(requestCtx, "session/cancel", acp.SessionIDParams{SessionID: value.ACPSessionID().String()})
		cancel()
		if err != nil {
			m.logger.Warn("cancel session before runtime restart", "session_id", value.ID(), "error", err)
		}
	}
}
