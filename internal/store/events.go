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

func (s *Store) AppendEvent(ctx context.Context, id domain.SessionID, eventType session.EventType, payload json.RawMessage) (session.Event, session.Projection, error) {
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

func (s *Store) EventsAfter(ctx context.Context, id domain.SessionID, revision uint64) ([]session.Event, error) {
	if err := s.ensureLiveSession(ctx, id); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT revision, type, payload_json FROM session_events
WHERE session_id = ? AND revision > ? ORDER BY revision`, id.String(), revision)
	if err != nil {
		return nil, fmt.Errorf("read session events: %w", err)
	}
	defer rows.Close()

	var events []session.Event
	for rows.Next() {
		var event session.Event
		var rawType string
		if err := rows.Scan(&event.Revision, &rawType, &event.Payload); err != nil {
			return nil, fmt.Errorf("scan session event: %w", err)
		}
		event.Type = session.EventType(rawType)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate session events: %w", err)
	}
	return events, nil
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
