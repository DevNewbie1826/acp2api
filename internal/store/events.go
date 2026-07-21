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
	defer func() { _ = transaction.Rollback() }()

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

func (s *Store) EventsAfter(ctx context.Context, id domain.SessionID, revision uint64) ([]session.Event, bool, error) {
	if err := s.ensureLiveSession(ctx, id); err != nil {
		return nil, false, err
	}
	if s.testReplayHook != nil {
		s.testReplayHook()
	}
	// Read events and the live session revision in one transaction so the
	// truncation decision is consistent with the returned window.
	transaction, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, false, fmt.Errorf("begin event replay: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	rows, err := transaction.QueryContext(ctx, `
SELECT revision, type, payload_json FROM session_events
WHERE session_id = ? AND revision > ? ORDER BY revision LIMIT ?`, id.String(), revision, maxReplayEvents+1)
	if err != nil {
		return nil, false, fmt.Errorf("read session events: %w", err)
	}
	defer func() { _ = rows.Close() }()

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

	var sessionRevision uint64
	err = transaction.QueryRowContext(ctx, `
SELECT revision FROM sessions WHERE id = ? AND deleted_at IS NULL`, id.String()).Scan(&sessionRevision)
	if errors.Is(err, sql.ErrNoRows) {
		// Session was hard-deleted between the preflight check and this read.
		// No replay rows exist; return what we have so the caller can still
		// consume the buffered terminal event from its subscription.
		return events, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read session revision: %w", err)
	}
	// A gap between the requested cursor and the first retained event means the
	// history was compacted; the consumer must fall back to a snapshot. Guard
	// the adjacency math against uint64 overflow at the cursor boundary.
	if len(events) > 0 {
		if events[0].Revision == 0 || events[0].Revision-1 > revision {
			return nil, true, nil
		}
	} else if sessionRevision > revision {
		return nil, true, nil
	}
	return events, false, nil
}
