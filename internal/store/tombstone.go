package store

import (
	"context"
	"encoding/json"
	"fmt"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (s *Store) TombstoneSession(ctx context.Context, id domain.SessionID, commandID *domain.CommandID) (session.Event, error) {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Event{}, fmt.Errorf("begin session deletion: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()
	if deleted, err := tombstonedTx(ctx, transaction, id); err != nil {
		return session.Event{}, err
	} else if deleted {
		return session.Event{}, fmt.Errorf("%w: session %s", domain.ErrDeleted, id)
	}
	current, err := loadProjectionTx(ctx, transaction, id)
	if err != nil {
		return session.Event{}, err
	}
	event := session.Event{Revision: current.Revision + 1, Type: session.EventSessionDeleted, Payload: json.RawMessage(`{}`)}
	next, err := session.Apply(current, event)
	if err != nil {
		return session.Event{}, err
	}
	encoded, err := json.Marshal(next)
	if err != nil {
		return session.Event{}, fmt.Errorf("encode deleted projection: %w", err)
	}
	now := unixMillis(s.now())
	var command any
	if commandID != nil {
		command = commandID.String()
	}
	if _, err := transaction.ExecContext(ctx, `
INSERT INTO session_events (session_id, revision, type, payload_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		id.String(), event.Revision, string(event.Type), event.Payload, now); err != nil {
		return session.Event{}, translateConstraint(err, "append deletion event")
	}
	if _, err := transaction.ExecContext(ctx, `
UPDATE session_projection SET projection_json = ?, updated_at = ? WHERE session_id = ?`, encoded, now, id.String()); err != nil {
		return session.Event{}, fmt.Errorf("update deleted projection: %w", err)
	}
	if _, err := transaction.ExecContext(ctx, `
UPDATE sessions SET state = ?, revision = ?, deleted_at = ?, updated_at = ? WHERE id = ?`,
		domain.SessionStatusDeleted.String(), event.Revision, now, now, id.String()); err != nil {
		return session.Event{}, fmt.Errorf("mark session deleted: %w", err)
	}
	if _, err := transaction.ExecContext(ctx, `
INSERT INTO tombstones (session_id, delete_command_id, deleted_at) VALUES (?, ?, ?)`, id.String(), command, now); err != nil {
		return session.Event{}, translateConstraint(err, "create tombstone")
	}
	if commandID != nil {
		result, err := transaction.ExecContext(
			ctx, `
UPDATE commands
SET state = ?, response_status = ?, updated_at = ?
WHERE id = ? AND state IN (?, ?, ?)`,
			domain.CommandStatusSucceeded.String(),
			204,
			now,
			commandID.String(),
			domain.CommandStatusQueued.String(),
			domain.CommandStatusDispatching.String(),
			domain.CommandStatusRunning.String(),
		)
		if err != nil {
			return session.Event{}, fmt.Errorf("complete deletion command: %w", err)
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return session.Event{}, fmt.Errorf("deletion command rows: %w", err)
		}
		if changed != 1 {
			return session.Event{}, fmt.Errorf("%w: deletion command %s", domain.ErrConflict, commandID)
		}
	}
	if err := transaction.Commit(); err != nil {
		return session.Event{}, fmt.Errorf("commit session deletion: %w", err)
	}
	return event, nil
}
