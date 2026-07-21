package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

// PurgeResult holds counts of entities hard-deleted by PurgeDeleted.
// Rows is the aggregate number of database rows removed (session children,
// runtimes, workspaces) and drives vacuum reclamation decisions.
type PurgeResult struct {
	Sessions   int64
	Runtimes   int64
	Workspaces int64
	Rows       int64
}

// HardDeleteSession permanently removes a session and ALL its children in one transaction.
// Order: session_events → session_projection → commands → tombstones → sessions.
// Returns number of events deleted (for logging).
func (s *Store) HardDeleteSession(ctx context.Context, id domain.SessionID) (int64, error) {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin hard delete session: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	eventsDeleted, _, err := hardDeleteSessionTx(ctx, transaction, id)
	if err != nil {
		return 0, err
	}

	if err := transaction.Commit(); err != nil {
		return 0, fmt.Errorf("commit hard delete session: %w", err)
	}
	return eventsDeleted, nil
}

func hardDeleteSessionTx(ctx context.Context, transaction *sql.Tx, id domain.SessionID) (int64, int64, error) {
	sid := id.String()
	var totalRows int64

	result, err := transaction.ExecContext(ctx, `
DELETE FROM session_events WHERE session_id = ?`, sid)
	if err != nil {
		return 0, 0, fmt.Errorf("delete session events: %w", err)
	}
	eventsDeleted, err := result.RowsAffected()
	if err != nil {
		return 0, 0, fmt.Errorf("session events rows: %w", err)
	}
	totalRows += eventsDeleted

	projectionResult, err := transaction.ExecContext(ctx, `
DELETE FROM session_projection WHERE session_id = ?`, sid)
	if err != nil {
		return 0, 0, fmt.Errorf("delete session projection: %w", err)
	}
	projectionRows, err := projectionResult.RowsAffected()
	if err != nil {
		return 0, 0, fmt.Errorf("session projection rows: %w", err)
	}
	totalRows += projectionRows

	commandResult, err := transaction.ExecContext(ctx, `
DELETE FROM commands WHERE session_id = ?`, sid)
	if err != nil {
		return 0, 0, fmt.Errorf("delete session commands: %w", err)
	}
	commandRows, err := commandResult.RowsAffected()
	if err != nil {
		return 0, 0, fmt.Errorf("session command rows: %w", err)
	}
	totalRows += commandRows

	tombstoneResult, err := transaction.ExecContext(ctx, `
DELETE FROM tombstones WHERE session_id = ?`, sid)
	if err != nil {
		return 0, 0, fmt.Errorf("delete session tombstone: %w", err)
	}
	tombstoneRows, err := tombstoneResult.RowsAffected()
	if err != nil {
		return 0, 0, fmt.Errorf("session tombstone rows: %w", err)
	}
	totalRows += tombstoneRows

	sessionResult, err := transaction.ExecContext(ctx, `
DELETE FROM sessions WHERE id = ?`, sid)
	if err != nil {
		return 0, 0, fmt.Errorf("delete session: %w", err)
	}
	sessionRows, err := sessionResult.RowsAffected()
	if err != nil {
		return 0, 0, fmt.Errorf("session rows: %w", err)
	}
	totalRows += sessionRows

	return eventsDeleted, totalRows, nil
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
	defer func() { _ = transaction.Rollback() }()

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
			_ = rows.Close()
			return PurgeResult{}, fmt.Errorf("scan deleted session: %w", err)
		}
		sessionIDs = append(sessionIDs, id)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return PurgeResult{}, fmt.Errorf("iterate deleted sessions: %w", err)
	}

	for _, sid := range sessionIDs {
		_, sessionRows, err := hardDeleteSessionTx(ctx, transaction, domain.SessionID(sid))
		if err != nil {
			return PurgeResult{}, err
		}
		result.Sessions++
		result.Rows += sessionRows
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
	result.Rows += result.Runtimes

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
	result.Rows += result.Workspaces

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

// HardDeleteSessionWithReceipt atomically reads the session's current
// projection revision, records a delete receipt keyed by (session_id,
// idempotency_key), hard-deletes the session subtree, and returns the
// session.deleted event at currentRevision+1. The receipt survives the
// cascade (no foreign key) so a retried DELETE can replay the 204 outcome.
func (s *Store) HardDeleteSessionWithReceipt(ctx context.Context, id domain.SessionID, idempotencyKey string, responseStatus int, receiptTTL time.Duration) (session.Event, error) {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Event{}, fmt.Errorf("begin hard delete with receipt: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	current, err := loadProjectionTx(ctx, transaction, id)
	if err != nil {
		return session.Event{}, err
	}
	event := session.Event{Revision: current.Revision + 1, Type: session.EventSessionDeleted, Payload: json.RawMessage(`{}`)}

	now := unixMillis(s.now())
	if _, err := transaction.ExecContext(ctx, `
INSERT INTO delete_receipts (session_id, idempotency_key, response_status, created_at, expires_at)
VALUES (?, ?, ?, ?, ?)`,
		id.String(), idempotencyKey, responseStatus, now, unixMillis(s.now().Add(receiptTTL))); err != nil {
		return session.Event{}, translateConstraint(err, "record delete receipt")
	}
	if _, _, err := hardDeleteSessionTx(ctx, transaction, id); err != nil {
		return session.Event{}, err
	}
	if err := transaction.Commit(); err != nil {
		return session.Event{}, fmt.Errorf("commit hard delete with receipt: %w", err)
	}
	return event, nil
}

// GetDeleteReceipt returns the recorded response status for a completed
// delete. Returns domain.ErrNotFound when no unexpired receipt exists.
func (s *Store) GetDeleteReceipt(ctx context.Context, id domain.SessionID, idempotencyKey string) (int, error) {
	var status int
	err := s.db.QueryRowContext(ctx, `
SELECT response_status FROM delete_receipts
WHERE session_id = ? AND idempotency_key = ? AND expires_at > ?`,
		id.String(), idempotencyKey, unixMillis(s.now())).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("%w: delete receipt", domain.ErrNotFound)
	}
	if err != nil {
		return 0, fmt.Errorf("read delete receipt: %w", err)
	}
	return status, nil
}

// PruneDeleteReceipts removes expired delete receipts.
func (s *Store) PruneDeleteReceipts(ctx context.Context) (int64, error) {
	result, err := s.db.ExecContext(ctx, `DELETE FROM delete_receipts WHERE expires_at <= ?`, unixMillis(s.now()))
	if err != nil {
		return 0, fmt.Errorf("prune delete receipts: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("delete receipt rows: %w", err)
	}
	return deleted, nil
}
