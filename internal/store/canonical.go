package store

import (
	"encoding/json"
	"fmt"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func canonicalEvent(event session.Event, projection session.Projection) (session.Event, error) {
	switch event.Type {
	case session.EventTool, session.EventToolPatch:
	default:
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
	event.Type = session.EventTool
	event.Payload = encoded
	return event, nil
}
