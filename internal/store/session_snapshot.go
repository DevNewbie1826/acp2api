package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

// SessionSnapshot pairs a live session with its projection read from the same
// SQLite snapshot, so list responses never mix a session row with a stale or
// missing projection.
type SessionSnapshot struct {
	Session    domain.Session
	Projection session.Projection
}

// scanSessionSnapshot decodes a joined session+projection row (9 columns:
// the 8 session fields followed by projection_json).
func scanSessionSnapshot(scanner rowScanner) (SessionSnapshot, error) {
	var rawID, rawWorkspaceID, rawRuntimeID, rawACP, rawStatus string
	var revision uint64
	var createdAt, updatedAt int64
	var encoded []byte
	if err := scanner.Scan(&rawID, &rawWorkspaceID, &rawRuntimeID, &rawACP, &rawStatus, &revision, &createdAt, &updatedAt, &encoded); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return SessionSnapshot{}, fmt.Errorf("%w: session", domain.ErrNotFound)
		}
		return SessionSnapshot{}, fmt.Errorf("scan session snapshot: %w", err)
	}
	sid, err := domain.ParseSessionID(rawID)
	if err != nil {
		return SessionSnapshot{}, err
	}
	workspaceID, err := domain.ParseWorkspaceID(rawWorkspaceID)
	if err != nil {
		return SessionSnapshot{}, err
	}
	runtimeID, err := domain.ParseRuntimeID(rawRuntimeID)
	if err != nil {
		return SessionSnapshot{}, err
	}
	acpID, err := domain.ParseACPSessionID(rawACP)
	if err != nil {
		return SessionSnapshot{}, err
	}
	status, err := domain.ParseSessionStatus(rawStatus)
	if err != nil {
		return SessionSnapshot{}, err
	}
	value, err := domain.NewSession(sid, workspaceID, runtimeID, acpID, status, revision, fromUnixMillis(createdAt), fromUnixMillis(updatedAt))
	if err != nil {
		return SessionSnapshot{}, err
	}
	var projection session.Projection
	if err := json.Unmarshal(encoded, &projection); err != nil {
		return SessionSnapshot{}, fmt.Errorf("decode session projection: %w", err)
	}
	return SessionSnapshot{Session: value, Projection: projection}, nil
}

// GetSessionSnapshot reads a live session and its projection from a single
// statement, so both values come from the same SQLite snapshot.
func (s *Store) GetSessionSnapshot(ctx context.Context, id domain.SessionID) (domain.Session, session.Projection, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT s.id, s.workspace_id, s.runtime_id, s.acp_session_id, s.state, s.revision, s.created_at, s.updated_at,
       p.projection_json
FROM sessions s
JOIN session_projection p ON p.session_id = s.id
WHERE s.id = ? AND s.deleted_at IS NULL`, id.String())
	snapshot, err := scanSessionSnapshot(row)
	if err != nil {
		return domain.Session{}, session.Projection{}, err
	}
	return snapshot.Session, snapshot.Projection, nil
}

// ListSessionSnapshots returns live sessions matching filter together with
// their projections in a single statement.
func (s *Store) ListSessionSnapshots(ctx context.Context, filter SessionFilter) ([]SessionSnapshot, error) {
	query := `
SELECT s.id, s.workspace_id, s.runtime_id, s.acp_session_id, s.state, s.revision, s.created_at, s.updated_at, p.projection_json
FROM sessions s
JOIN session_projection p ON p.session_id = s.id
WHERE s.deleted_at IS NULL`
	args := []any{}
	if filter.WorkspaceID != nil {
		query += " AND s.workspace_id = ?"
		args = append(args, filter.WorkspaceID.String())
	}
	if filter.RuntimeID != nil {
		query += " AND s.runtime_id = ?"
		args = append(args, filter.RuntimeID.String())
	}
	query += " ORDER BY s.created_at, s.id"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list session snapshots: %w", err)
	}
	defer func() { _ = rows.Close() }()

	snapshots := []SessionSnapshot{}
	for rows.Next() {
		snapshot, err := scanSessionSnapshot(rows)
		if err != nil {
			return nil, err
		}
		snapshots = append(snapshots, snapshot)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate session snapshots: %w", err)
	}
	return snapshots, nil
}
