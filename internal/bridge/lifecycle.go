package bridge

import (
	"context"

	"acp2api/internal/domain"
)

func (m *Manager) Restore(ctx context.Context) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	recovered, err := m.store.MarkUnfinishedCommandsRecoveryRequired(ctx)
	if err != nil {
		return err
	}
	if recovered > 0 {
		m.logger.Warn("marked unfinished commands recovery required", "count", recovered)
	}
	runtimes, err := m.store.ListRuntimes(ctx)
	if err != nil {
		return err
	}
	for _, runtime := range runtimes {
		if runtime.Status() == domain.RuntimeStatusStopped || runtime.Status() == domain.RuntimeStatusFailed {
			continue
		}
		live, err := m.startRuntime(ctx, runtime)
		if err != nil {
			m.logger.Error("restore runtime", "runtime_id", runtime.ID(), "error", err)
			continue
		}
		m.recoverRuntimeSessions(ctx, live)
	}
	return nil
}

func (m *Manager) Close() {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	m.mu.Lock()
	runtimes := m.runtimes
	m.runtimes = make(map[domain.RuntimeID]*liveRuntime)
	m.mu.Unlock()
	for _, runtime := range runtimes {
		m.stopRuntime(runtime)
	}
}
