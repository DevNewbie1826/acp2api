package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

type SessionFilter struct {
	WorkspaceID *domain.WorkspaceID
	RuntimeID   *domain.RuntimeID
}

func (s *Store) CreateSession(ctx context.Context, value domain.Session, projection session.Projection) error {
	if projection.Revision != value.Revision() {
		return fmt.Errorf("%w: projection and session revisions differ", domain.ErrConflict)
	}
	encodedProjection, err := json.Marshal(projection)
	if err != nil {
		return fmt.Errorf("encode session projection: %w", err)
	}
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin session creation: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	result, err := transaction.ExecContext(
		ctx, `
INSERT INTO sessions (id, workspace_id, runtime_id, acp_session_id, state, revision, created_at, updated_at)
SELECT ?, w.id, r.id, ?, ?, ?, ?, ?
FROM workspaces w, runtimes r
WHERE w.id = ? AND w.deleted_at IS NULL
  AND r.id = ? AND r.deleted_at IS NULL`,
		value.ID().String(),
		value.ACPSessionID().String(),
		value.Status().String(),
		value.Revision(),
		unixMillis(value.CreatedAt()),
		unixMillis(value.UpdatedAt()),
		value.WorkspaceID().String(),
		value.RuntimeID().String(),
	)
	if err != nil {
		return translateConstraint(err, "create session")
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("create session rows: %w", err)
	}
	if inserted == 0 {
		return fmt.Errorf("%w: workspace or runtime for session %s", domain.ErrNotFound, value.ID())
	}
	_, err = transaction.ExecContext(
		ctx, `
INSERT INTO session_projection (session_id, projection_json, updated_at) VALUES (?, ?, ?)`,
		value.ID().String(),
		encodedProjection,
		unixMillis(value.UpdatedAt()),
	)
	if err != nil {
		return translateConstraint(err, "create session projection")
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("commit session creation: %w", err)
	}
	return nil
}

func (s *Store) GetSession(ctx context.Context, id domain.SessionID) (domain.Session, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, workspace_id, runtime_id, acp_session_id, state, revision, created_at, updated_at
FROM sessions WHERE id = ? AND deleted_at IS NULL`, id.String())
	return scanSession(row)
}

func (s *Store) FindSessionByACP(ctx context.Context, runtimeID domain.RuntimeID, acpSessionID domain.ACPSessionID) (domain.Session, error) {
	row := s.db.QueryRowContext(
		ctx, `
SELECT id, workspace_id, runtime_id, acp_session_id, state, revision, created_at, updated_at
FROM sessions
WHERE runtime_id = ? AND acp_session_id = ? AND deleted_at IS NULL`,
		runtimeID.String(),
		acpSessionID.String(),
	)
	return scanSession(row)
}

func (s *Store) UpdateSession(ctx context.Context, value domain.Session) error {
	result, err := s.db.ExecContext(
		ctx, `
UPDATE sessions SET state = ?, updated_at = ?
WHERE id = ? AND deleted_at IS NULL`,
		value.Status().String(),
		unixMillis(value.UpdatedAt()),
		value.ID().String(),
	)
	if err != nil {
		return fmt.Errorf("update session: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("session update rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: session %s", domain.ErrNotFound, value.ID())
	}
	return nil
}

// SetIdleIfActive atomically transitions a session from active to idle.
// Returns domain.ErrConflict when the session is no longer active (e.g. closed
// concurrently), letting the caller treat that as the expected lost race.
func (s *Store) SetIdleIfActive(ctx context.Context, id domain.SessionID, updatedAt time.Time) error {
	result, err := s.db.ExecContext(
		ctx, `
UPDATE sessions SET state = ?, updated_at = ?
WHERE id = ? AND deleted_at IS NULL AND state = ?`,
		domain.SessionStatusIdle.String(),
		unixMillis(updatedAt),
		id.String(),
		domain.SessionStatusActive.String(),
	)
	if err != nil {
		return fmt.Errorf("set session idle: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set session idle rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: session %s is no longer active", domain.ErrConflict, id)
	}
	return nil
}

func (s *Store) ListSessions(ctx context.Context, filter SessionFilter) ([]domain.Session, error) {
	var clauses []string
	var arguments []any
	clauses = append(clauses, "deleted_at IS NULL")
	if filter.WorkspaceID != nil {
		clauses = append(clauses, "workspace_id = ?")
		arguments = append(arguments, filter.WorkspaceID.String())
	}
	if filter.RuntimeID != nil {
		clauses = append(clauses, "runtime_id = ?")
		arguments = append(arguments, filter.RuntimeID.String())
	}
	query := `
SELECT id, workspace_id, runtime_id, acp_session_id, state, revision, created_at, updated_at
FROM sessions WHERE ` + strings.Join(clauses, " AND ") + " ORDER BY created_at, id"
	rows, err := s.db.QueryContext(ctx, query, arguments...)
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var sessions []domain.Session
	for rows.Next() {
		value, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		sessions = append(sessions, value)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sessions: %w", err)
	}
	return sessions, nil
}

func (s *Store) Projection(ctx context.Context, id domain.SessionID) (session.Projection, error) {
	if err := s.ensureLiveSession(ctx, id); err != nil {
		return session.Projection{}, err
	}
	row := s.db.QueryRowContext(ctx, `SELECT projection_json FROM session_projection WHERE session_id = ?`, id.String())
	var encoded []byte
	if err := row.Scan(&encoded); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return session.Projection{}, fmt.Errorf("%w: session projection", domain.ErrNotFound)
		}
		return session.Projection{}, fmt.Errorf("read session projection: %w", err)
	}
	var projection session.Projection
	if err := json.Unmarshal(encoded, &projection); err != nil {
		return session.Projection{}, fmt.Errorf("decode session projection: %w", err)
	}
	return projection, nil
}

func (s *Store) ensureLiveSession(ctx context.Context, id domain.SessionID) error {
	var deletedAt sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT deleted_at FROM sessions WHERE id = ?`, id.String()).Scan(&deletedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: session %s", domain.ErrNotFound, id)
	}
	if err != nil {
		return fmt.Errorf("read session state: %w", err)
	}
	if deletedAt.Valid {
		return fmt.Errorf("%w: session %s", domain.ErrNotFound, id)
	}
	return nil
}

func scanSession(scanner rowScanner) (domain.Session, error) {
	var rawID, rawWorkspaceID, rawRuntimeID, rawACP, rawStatus string
	var revision uint64
	var createdAt, updatedAt int64
	if err := scanner.Scan(&rawID, &rawWorkspaceID, &rawRuntimeID, &rawACP, &rawStatus, &revision, &createdAt, &updatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Session{}, fmt.Errorf("%w: session", domain.ErrNotFound)
		}
		return domain.Session{}, fmt.Errorf("scan session: %w", err)
	}
	id, err := domain.ParseSessionID(rawID)
	if err != nil {
		return domain.Session{}, err
	}
	workspaceID, err := domain.ParseWorkspaceID(rawWorkspaceID)
	if err != nil {
		return domain.Session{}, err
	}
	runtimeID, err := domain.ParseRuntimeID(rawRuntimeID)
	if err != nil {
		return domain.Session{}, err
	}
	acpID, err := domain.ParseACPSessionID(rawACP)
	if err != nil {
		return domain.Session{}, err
	}
	status, err := domain.ParseSessionStatus(rawStatus)
	if err != nil {
		return domain.Session{}, err
	}
	return domain.NewSession(id, workspaceID, runtimeID, acpID, status, revision, fromUnixMillis(createdAt), fromUnixMillis(updatedAt))
}
