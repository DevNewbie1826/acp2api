package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"acp2api/internal/domain"
)

// PurgeResult holds counts of entities hard-deleted by PurgeDeleted.
type PurgeResult struct {
	Sessions   int64
	Runtimes   int64
	Workspaces int64
}

// HardDeleteSession permanently removes a session and ALL its children in one transaction.
// Order: session_events → session_projection → commands → tombstones → sessions.
// Returns number of events deleted (for logging).
func (s *Store) HardDeleteSession(ctx context.Context, id domain.SessionID) (int64, error) {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin hard delete session: %w", err)
	}
	defer transaction.Rollback()

	eventsDeleted, err := hardDeleteSessionTx(ctx, transaction, id)
	if err != nil {
		return 0, err
	}

	if err := transaction.Commit(); err != nil {
		return 0, fmt.Errorf("commit hard delete session: %w", err)
	}
	return eventsDeleted, nil
}

func hardDeleteSessionTx(ctx context.Context, transaction *sql.Tx, id domain.SessionID) (int64, error) {
	sid := id.String()

	result, err := transaction.ExecContext(ctx, `
DELETE FROM session_events WHERE session_id = ?`, sid)
	if err != nil {
		return 0, fmt.Errorf("delete session events: %w", err)
	}
	eventsDeleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("session events rows: %w", err)
	}

	if _, err := transaction.ExecContext(ctx, `
DELETE FROM session_projection WHERE session_id = ?`, sid); err != nil {
		return 0, fmt.Errorf("delete session projection: %w", err)
	}

	if _, err := transaction.ExecContext(ctx, `
DELETE FROM commands WHERE session_id = ?`, sid); err != nil {
		return 0, fmt.Errorf("delete session commands: %w", err)
	}

	if _, err := transaction.ExecContext(ctx, `
DELETE FROM tombstones WHERE session_id = ?`, sid); err != nil {
		return 0, fmt.Errorf("delete session tombstone: %w", err)
	}

	if _, err := transaction.ExecContext(ctx, `
DELETE FROM sessions WHERE id = ?`, sid); err != nil {
		return 0, fmt.Errorf("delete session: %w", err)
	}

	return eventsDeleted, nil
}

// CompactEvents removes old events for live sessions (deleted_at IS NULL),
// keeping the most recent retain events per session.
// Returns total events deleted.
func (s *Store) CompactEvents(ctx context.Context, retain int) (int64, error) {
	result, err := s.db.ExecContext(ctx, `
DELETE FROM session_events
WHERE session_id IN (SELECT id FROM sessions WHERE deleted_at IS NULL)
  AND revision <= (
    SELECT s.revision - ? FROM sessions s WHERE s.id = session_events.session_id
  )`, retain)
	if err != nil {
		return 0, fmt.Errorf("compact events: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("compact events rows: %w", err)
	}
	return deleted, nil
}

// PruneCommands deletes terminal commands (succeeded, cancelled, failed) older than maxAge.
// Returns rows deleted.
func (s *Store) PruneCommands(ctx context.Context, maxAge time.Duration) (int64, error) {
	cutoff := unixMillis(s.now().Add(-maxAge))
	result, err := s.db.ExecContext(ctx, `
DELETE FROM commands
WHERE state IN ('succeeded', 'cancelled', 'failed')
  AND updated_at < ?`, cutoff)
	if err != nil {
		return 0, fmt.Errorf("prune commands: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("prune commands rows: %w", err)
	}
	return deleted, nil
}

// PurgeDeleted hard-deletes soft-deleted sessions, runtimes, and workspaces older than maxAge.
// For sessions: cascade delete (same child order as HardDeleteSession).
// For runtimes: only if no sessions reference them (even soft-deleted ones).
// For workspaces: only if no sessions reference them.
func (s *Store) PurgeDeleted(ctx context.Context, maxAge time.Duration) (PurgeResult, error) {
	cutoff := unixMillis(s.now().Add(-maxAge))

	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return PurgeResult{}, fmt.Errorf("begin purge deleted: %w", err)
	}
	defer transaction.Rollback()

	var result PurgeResult

	// Find and cascade-delete soft-deleted sessions.
	rows, err := transaction.QueryContext(ctx, `
SELECT id FROM sessions WHERE deleted_at IS NOT NULL AND deleted_at < ?`, cutoff)
	if err != nil {
		return PurgeResult{}, fmt.Errorf("query deleted sessions: %w", err)
	}
	var sessionIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return PurgeResult{}, fmt.Errorf("scan deleted session: %w", err)
		}
		sessionIDs = append(sessionIDs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return PurgeResult{}, fmt.Errorf("iterate deleted sessions: %w", err)
	}

	for _, sid := range sessionIDs {
		if _, err := hardDeleteSessionTx(ctx, transaction, domain.SessionID(sid)); err != nil {
			return PurgeResult{}, err
		}
		result.Sessions++
	}

	// Delete soft-deleted runtimes with no remaining sessions referencing them.
	rtResult, err := transaction.ExecContext(ctx, `
DELETE FROM runtimes
WHERE deleted_at IS NOT NULL AND deleted_at < ?
  AND id NOT IN (SELECT runtime_id FROM sessions)`, cutoff)
	if err != nil {
		return PurgeResult{}, fmt.Errorf("delete stale runtimes: %w", err)
	}
	result.Runtimes, err = rtResult.RowsAffected()
	if err != nil {
		return PurgeResult{}, fmt.Errorf("stale runtimes rows: %w", err)
	}

	// Delete soft-deleted workspaces with no remaining sessions referencing them.
	wsResult, err := transaction.ExecContext(ctx, `
DELETE FROM workspaces
WHERE deleted_at IS NOT NULL AND deleted_at < ?
  AND id NOT IN (SELECT workspace_id FROM sessions)`, cutoff)
	if err != nil {
		return PurgeResult{}, fmt.Errorf("delete stale workspaces: %w", err)
	}
	result.Workspaces, err = wsResult.RowsAffected()
	if err != nil {
		return PurgeResult{}, fmt.Errorf("stale workspaces rows: %w", err)
	}

	if err := transaction.Commit(); err != nil {
		return PurgeResult{}, fmt.Errorf("commit purge deleted: %w", err)
	}
	return result, nil
}

// Vacuum reclaims freed pages. Blocks other writers briefly.
func (s *Store) Vacuum(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, "VACUUM"); err != nil {
		return fmt.Errorf("vacuum database: %w", err)
	}
	return nil
}
