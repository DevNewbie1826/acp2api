package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"acp2api/internal/domain"
)

func (s *Store) CreateWorkspace(ctx context.Context, workspace domain.Workspace) error {
	_, err := s.db.ExecContext(
		ctx, `
INSERT INTO workspaces (id, root_path, created_at, updated_at)
VALUES (?, ?, ?, ?)`,
		workspace.ID().String(),
		workspace.RootPath(),
		unixMillis(workspace.CreatedAt()),
		unixMillis(workspace.UpdatedAt()),
	)
	if err != nil {
		return translateConstraint(err, "create workspace")
	}
	return nil
}

func (s *Store) GetWorkspace(ctx context.Context, id domain.WorkspaceID) (domain.Workspace, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, root_path, created_at, updated_at
FROM workspaces WHERE id = ? AND deleted_at IS NULL`, id.String())
	return scanWorkspace(row)
}

func (s *Store) ListWorkspaces(ctx context.Context) ([]domain.Workspace, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, root_path, created_at, updated_at
FROM workspaces WHERE deleted_at IS NULL ORDER BY created_at, id`)
	if err != nil {
		return nil, fmt.Errorf("list workspaces: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var workspaces []domain.Workspace
	for rows.Next() {
		workspace, err := scanWorkspace(rows)
		if err != nil {
			return nil, err
		}
		workspaces = append(workspaces, workspace)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workspaces: %w", err)
	}
	return workspaces, nil
}

func (s *Store) DeleteWorkspace(ctx context.Context, id domain.WorkspaceID) error {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin workspace deletion: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	var activeSessions int
	if err := transaction.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sessions WHERE workspace_id = ? AND deleted_at IS NULL`, id.String()).Scan(&activeSessions); err != nil {
		return fmt.Errorf("count workspace sessions: %w", err)
	}
	if activeSessions > 0 {
		return fmt.Errorf("%w: workspace has active sessions", domain.ErrConflict)
	}
	now := unixMillis(s.now())
	result, err := transaction.ExecContext(ctx, `UPDATE workspaces SET deleted_at = ?, updated_at = ? WHERE id = ? AND deleted_at IS NULL`,
		now, now, id.String())
	if err != nil {
		return fmt.Errorf("delete workspace: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("workspace deletion rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: workspace %s", domain.ErrNotFound, id)
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("commit workspace deletion: %w", err)
	}
	return nil
}

type rowScanner interface {
	Scan(...any) error
}

func scanWorkspace(scanner rowScanner) (domain.Workspace, error) {
	var rawID, rootPath string
	var createdAt, updatedAt int64
	if err := scanner.Scan(&rawID, &rootPath, &createdAt, &updatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Workspace{}, fmt.Errorf("%w: workspace", domain.ErrNotFound)
		}
		return domain.Workspace{}, fmt.Errorf("scan workspace: %w", err)
	}
	id, err := domain.ParseWorkspaceID(rawID)
	if err != nil {
		return domain.Workspace{}, fmt.Errorf("read workspace ID: %w", err)
	}
	workspace, err := domain.NewWorkspace(id, rootPath, fromUnixMillis(createdAt), fromUnixMillis(updatedAt))
	if err != nil {
		return domain.Workspace{}, fmt.Errorf("rehydrate workspace: %w", err)
	}
	return workspace, nil
}
