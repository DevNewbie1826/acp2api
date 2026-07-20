package bridge

import (
	"context"
	"fmt"
	"path/filepath"

	"acp2api/internal/domain"
)

func (m *Manager) CreateWorkspace(ctx context.Context, rootPath string) (domain.Workspace, error) {
	cleanPath := filepath.Clean(rootPath)
	id, err := domain.NewWorkspaceID()
	if err != nil {
		return domain.Workspace{}, fmt.Errorf("create workspace ID: %w", err)
	}
	now := m.clock.Now()
	workspace, err := domain.NewWorkspace(id, cleanPath, now, now)
	if err != nil {
		return domain.Workspace{}, err
	}
	if err := m.store.CreateWorkspace(ctx, workspace); err != nil {
		return domain.Workspace{}, err
	}
	return workspace, nil
}

func (m *Manager) GetWorkspace(ctx context.Context, id domain.WorkspaceID) (domain.Workspace, error) {
	return m.store.GetWorkspace(ctx, id)
}

func (m *Manager) ListWorkspaces(ctx context.Context) ([]domain.Workspace, error) {
	return m.store.ListWorkspaces(ctx)
}

func (m *Manager) DeleteWorkspace(ctx context.Context, id domain.WorkspaceID) error {
	return m.store.DeleteWorkspace(ctx, id)
}
