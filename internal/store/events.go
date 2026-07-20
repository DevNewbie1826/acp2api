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

const (
	maxEventPayloadBytes = 256 << 10
	maxProjectionBytes   = 8 << 20
	maxReplayEvents      = 1000
	maxReplayBytes       = 8 << 20
)

func (s *Store) AppendEvent(ctx context.Context, id domain.SessionID, eventType session.EventType, payload json.RawMessage) (session.Event, session.Projection, error) {
	if len(payload) > maxEventPayloadBytes {
		return session.Event{}, session.Projection{}, fmt.Errorf("%w: event payload exceeds %d bytes", domain.ErrConflict, maxEventPayloadBytes)
	}
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Event{}, session.Projection{}, fmt.Errorf("begin event append: %w", err)
	}
	defer transaction.Rollback()

	current, err := loadProjectionTx(ctx, transaction, id)
	if err != nil {
		return session.Event{}, session.Projection{}, err
	}
	if deleted, err := tombstonedTx(ctx, transaction, id); err != nil {
		return session.Event{}, session.Projection{}, err
	} else if deleted {
		return session.Event{}, session.Projection{}, fmt.Errorf("%w: session %s", domain.ErrDeleted, id)
	}
	event := session.Event{Revision: current.Revision + 1, Type: eventType, Payload: payload}
	next, err := session.Apply(current, event)
	if err != nil {
		return session.Event{}, session.Projection{}, err
	}
	event, err = canonicalEvent(event, next)
	if err != nil {
		return session.Event{}, session.Projection{}, err
	}
	encoded, err := json.Marshal(next)
	if err != nil {
		return session.Event{}, session.Projection{}, fmt.Errorf("encode next projection: %w", err)
	}
	if len(encoded) > maxProjectionBytes {
		return session.Event{}, session.Projection{}, fmt.Errorf("%w: session projection exceeds %d bytes", domain.ErrConflict, maxProjectionBytes)
	}
	now := unixMillis(s.now())
	if _, err := transaction.ExecContext(ctx, `
INSERT INTO session_events (session_id, revision, type, payload_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		id.String(), event.Revision, string(event.Type), event.Payload, now); err != nil {
		return session.Event{}, session.Projection{}, translateConstraint(err, "append event")
	}
	if _, err := transaction.ExecContext(ctx, `
UPDATE sessions SET revision = ?, updated_at = ? WHERE id = ? AND deleted_at IS NULL`,
		event.Revision, now, id.String()); err != nil {
		return session.Event{}, session.Projection{}, fmt.Errorf("update session revision: %w", err)
	}
	if _, err := transaction.ExecContext(ctx, `
UPDATE session_projection SET projection_json = ?, updated_at = ? WHERE session_id = ?`,
		encoded, now, id.String()); err != nil {
		return session.Event{}, session.Projection{}, fmt.Errorf("update session projection: %w", err)
	}
	if err := transaction.Commit(); err != nil {
		return session.Event{}, session.Projection{}, fmt.Errorf("commit event append: %w", err)
	}
	return event, next, nil
}

func canonicalEvent(event session.Event, projection session.Projection) (session.Event, error) {
	if event.Type != session.EventTool {
		return event, nil
	}
	var payload struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return session.Event{}, fmt.Errorf("decode tool event for canonicalization: %w", err)
	}
	tool, ok := projection.Tools[payload.ID]
	if !ok {
		return session.Event{}, fmt.Errorf("%w: canonical tool %q missing", domain.ErrConflict, payload.ID)
	}
	encoded, err := json.Marshal(tool)
	if err != nil {
		return session.Event{}, fmt.Errorf("encode canonical tool event: %w", err)
	}
	event.Payload = encoded
	return event, nil
}

func (s *Store) EventsAfter(ctx context.Context, id domain.SessionID, revision uint64) ([]session.Event, bool, error) {
	if err := s.ensureLiveSession(ctx, id); err != nil {
		return nil, false, err
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT revision, type, payload_json FROM session_events
WHERE session_id = ? AND revision > ? ORDER BY revision LIMIT ?`, id.String(), revision, maxReplayEvents+1)
	if err != nil {
		return nil, false, fmt.Errorf("read session events: %w", err)
	}
	defer rows.Close()

	var events []session.Event
	var replayBytes int
	for rows.Next() {
		var event session.Event
		var rawType string
		if err := rows.Scan(&event.Revision, &rawType, &event.Payload); err != nil {
			return nil, false, fmt.Errorf("scan session event: %w", err)
		}
		event.Type = session.EventType(rawType)
		replayBytes += len(event.Payload)
		if replayBytes > maxReplayBytes {
			return nil, true, nil
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterate session events: %w", err)
	}
	if len(events) > maxReplayEvents {
		return nil, true, nil
	}
	return events, false, nil
}

func (s *Store) TombstoneSession(ctx context.Context, id domain.SessionID, commandID *domain.CommandID) (session.Event, error) {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Event{}, fmt.Errorf("begin session deletion: %w", err)
	}
	defer transaction.Rollback()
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

func loadProjectionTx(ctx context.Context, transaction *sql.Tx, id domain.SessionID) (session.Projection, error) {
	var encoded []byte
	if err := transaction.QueryRowContext(ctx, `SELECT projection_json FROM session_projection WHERE session_id = ?`, id.String()).Scan(&encoded); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return session.Projection{}, fmt.Errorf("%w: session %s", domain.ErrNotFound, id)
		}
		return session.Projection{}, fmt.Errorf("read projection: %w", err)
	}
	var projection session.Projection
	if err := json.Unmarshal(encoded, &projection); err != nil {
		return session.Projection{}, fmt.Errorf("decode projection: %w", err)
	}
	return projection, nil
}

func tombstonedTx(ctx context.Context, transaction *sql.Tx, id domain.SessionID) (bool, error) {
	var exists int
	err := transaction.QueryRowContext(ctx, `SELECT 1 FROM tombstones WHERE session_id = ?`, id.String()).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read tombstone: %w", err)
	}
	return true, nil
}
