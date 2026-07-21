package bridge

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"acp2api/internal/domain"
)

func (m *Manager) CreateWorkspace(ctx context.Context, rootPath string) (domain.Workspace, error) {
	cleanPath, err := canonicalWorkspacePath(rootPath)
	if err != nil {
		return domain.Workspace{}, err
	}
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

func canonicalWorkspacePath(rootPath string) (string, error) {
	cleanPath := filepath.Clean(rootPath)
	if !filepath.IsAbs(cleanPath) {
		return "", fmt.Errorf("%w: workspace path must be absolute", domain.ErrInvalidWorkspace)
	}
	resolvedPath, err := filepath.EvalSymlinks(cleanPath)
	if err != nil {
		return "", fmt.Errorf("%w: resolve workspace path: %v", domain.ErrInvalidWorkspace, err)
	}
	info, err := os.Stat(resolvedPath)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("%w: workspace path must be an existing directory", domain.ErrInvalidWorkspace)
	}
	return resolvedPath, nil
}

func (m *Manager) GetWorkspace(ctx context.Context, id domain.WorkspaceID) (domain.Workspace, error) {
	return m.store.GetWorkspace(ctx, id)
}

func (m *Manager) ListWorkspaces(ctx context.Context) ([]domain.Workspace, error) {
	return m.store.ListWorkspaces(ctx)
}

func (m *Manager) DeleteWorkspace(ctx context.Context, id domain.WorkspaceID) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	return m.store.DeleteWorkspace(ctx, id)
}
