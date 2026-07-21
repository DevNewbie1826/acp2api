package session

import (
	"encoding/json"
	"fmt"

	"acp2api/internal/domain"
)

type EventType string

const (
	EventMessage        EventType = "message"
	EventTool           EventType = "tool"
	EventToolPatch      EventType = "tool_patch"
	EventTurn           EventType = "turn"
	EventRuntime        EventType = "runtime"
	EventSessionDeleted EventType = "session.deleted"
)

type Event struct {
	Revision uint64          `json:"revision"`
	Type     EventType       `json:"type"`
	Payload  json.RawMessage `json:"payload"`
}

type Message struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Tool struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"`
}

type Projection struct {
	Revision uint64          `json:"revision"`
	Status   string          `json:"status"`
	Turn     string          `json:"turn"`
	Messages []Message       `json:"messages"`
	Tools    map[string]Tool `json:"tools"`
	Deleted  bool            `json:"deleted"`
}

type messagePayload struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	Content string `json:"content"`
}

type toolPayload struct {
	ID     string  `json:"id"`
	Title  *string `json:"title"`
	Status string  `json:"status"`
}

type toolPatchPayload struct {
	ID     string  `json:"id"`
	Title  *string `json:"title,omitempty"`
	Status *string `json:"status,omitempty"`
}

type statusPayload struct {
	Status string `json:"status"`
}

func EmptyProjection() Projection {
	return Projection{Status: "creating", Messages: []Message{}, Tools: map[string]Tool{}}
}

func Apply(current Projection, event Event) (Projection, error) {
	if current.Deleted {
		return Projection{}, fmt.Errorf("%w: session is deleted", domain.ErrDeleted)
	}
	if event.Revision != current.Revision+1 {
		return Projection{}, fmt.Errorf("%w: got revision %d after %d", domain.ErrConflict, event.Revision, current.Revision)
	}
	if current.Tools == nil {
		current.Tools = map[string]Tool{}
	}

	switch event.Type {
	case EventMessage:
		var payload messagePayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return Projection{}, fmt.Errorf("decode message: %w", err)
		}
		if payload.ID == "" || payload.Role == "" {
			return Projection{}, fmt.Errorf("%w: message id and role are required", domain.ErrConflict)
		}
		current.Messages = appendOrExtend(current.Messages, Message(payload))
	case EventTool:
		var payload toolPayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return Projection{}, fmt.Errorf("decode tool: %w", err)
		}
		if payload.ID == "" || payload.Status == "" {
			return Projection{}, fmt.Errorf("%w: tool id and status are required", domain.ErrConflict)
		}
		title := ""
		if payload.Title != nil {
			title = *payload.Title
		} else if existing, ok := current.Tools[payload.ID]; ok {
			title = existing.Title
		}
		current.Tools[payload.ID] = Tool{ID: payload.ID, Title: title, Status: payload.Status}
	case EventToolPatch:
		var payload toolPatchPayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return Projection{}, fmt.Errorf("decode tool patch: %w", err)
		}
		if payload.ID == "" {
			return Projection{}, fmt.Errorf("%w: tool patch id is required", domain.ErrConflict)
		}
		existing, ok := current.Tools[payload.ID]
		if !ok {
			return Projection{}, fmt.Errorf("%w: tool patch for unknown tool %q", domain.ErrNotFound, payload.ID)
		}
		if payload.Title != nil {
			existing.Title = *payload.Title
		}
		if payload.Status != nil {
			if *payload.Status == "" {
				return Projection{}, fmt.Errorf("%w: tool status must not be empty", domain.ErrConflict)
			}
			existing.Status = *payload.Status
		}
		current.Tools[payload.ID] = existing
	case EventTurn:
		var payload statusPayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return Projection{}, fmt.Errorf("decode turn status: %w", err)
		}
		if payload.Status == "" {
			return Projection{}, fmt.Errorf("%w: turn status is required", domain.ErrConflict)
		}
		current.Turn = payload.Status
	case EventRuntime:
		var payload statusPayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return Projection{}, fmt.Errorf("decode runtime status: %w", err)
		}
		if payload.Status == "" {
			return Projection{}, fmt.Errorf("%w: runtime status is required", domain.ErrConflict)
		}
		current.Status = payload.Status
	case EventSessionDeleted:
		current.Deleted = true
		current.Status = "deleted"
	default:
		return Projection{}, fmt.Errorf("%w: event type %q", domain.ErrUnsupported, event.Type)
	}
	current.Revision = event.Revision
	return current, nil
}

func EncodePayload(value any) (json.RawMessage, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal event payload: %w", err)
	}
	return payload, nil
}

func appendOrExtend(messages []Message, next Message) []Message {
	for index := len(messages) - 1; index >= 0; index-- {
		if messages[index].ID == next.ID {
			messages[index].Content += next.Content
			return messages
		}
	}
	return append(messages, next)
}
