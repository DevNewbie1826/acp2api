package bridge

import (
	"context"

	"acp2api/internal/domain"
)

func (m *Manager) GetRuntime(ctx context.Context, id domain.RuntimeID) (domain.Runtime, error) {
	return m.store.GetRuntime(ctx, id)
}

func (m *Manager) ListRuntimes(ctx context.Context) ([]domain.Runtime, error) {
	return m.store.ListRuntimes(ctx)
}
