package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) recordACPUpdate(runtime *liveRuntime, notification acp.Notification) {
	if notification.Method != "session/update" || !m.isCurrent(runtime) {
		return
	}
	var params acp.SessionUpdateParams
	if err := json.Unmarshal(notification.Params, &params); err != nil {
		m.logger.Error("decode ACP update", "runtime_id", runtime.value.ID(), "error", err)
		return
	}
	acpSessionID, err := domain.ParseACPSessionID(params.SessionID)
	if err != nil {
		m.logger.Error("invalid ACP session update", "runtime_id", runtime.value.ID(), "error", err)
		return
	}
	value, err := m.store.FindSessionByACP(context.Background(), runtime.value.ID(), acpSessionID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			if !m.bufferPendingUpdate(runtime.value.ID(), acpSessionID, params.Update) {
				m.logger.Error("pending ACP update buffer exhausted", "runtime_id", runtime.value.ID(), "acp_session_id", acpSessionID)
				go m.stopRuntime(runtime)
				return
			}
			m.flushPendingIfMapped(context.Background(), runtime, acpSessionID)
		} else {
			m.logger.Error("find bridge session for ACP update", "error", err)
		}
		return
	}
	m.recordMappedACPUpdate(runtime, value, params.Update)
}

// recordMappedACPUpdate persists one ACP update and publishes the resulting
// event while holding the session delivery lock, so appends and their hub
// publication stay in ACP arrival order relative to buffered-flush replays.
func (m *Manager) recordMappedACPUpdate(runtime *liveRuntime, value domain.Session, update json.RawMessage) {
	entry := m.acquireDeliveryLock(value.ID())
	defer m.releaseDeliveryLock(value.ID(), entry)
	m.recordMappedACPUpdateLocked(runtime, value, update)
}

// recordMappedACPUpdateLocked persists and publishes one update. Callers must
// hold the session delivery lock.
func (m *Manager) recordMappedACPUpdateLocked(runtime *liveRuntime, value domain.Session, update json.RawMessage) {
	if m.isRecovering(value.ID()) {
		return
	}
	eventType, payload, err := normalizeACPUpdate(update)
	if err != nil {
		m.logger.Error("normalize ACP update", "session_id", value.ID(), "error", err)
		return
	}
	event, _, err := m.store.AppendEvent(context.Background(), value.ID(), eventType, payload)
	if err != nil {
		if errors.Is(err, domain.ErrConflict) {
			m.logger.Error("session projection limit reached", "session_id", value.ID(), "error", err)
			go m.failRuntimeSessions(runtime)
		} else if !errors.Is(err, domain.ErrDeleted) {
			m.logger.Error("persist ACP update", "session_id", value.ID(), "error", err)
		}
		return
	}
	m.hub.Publish(value.ID(), event)
}

// failRuntimeSessions marks every session on the runtime unavailable and stops
// it, but only when the runtime is still the live map entry. A concurrent
// restart replaces that entry; delayed cleanup from the old runtime must not
// touch the replacement. The client is closed outside lifecycleMu so
// watchRuntime can acquire the lock and persist the stopped sentinel without
// blocking. The map entry is NOT removed here: watchRuntime replaces it with a
// stopped sentinel that RestartRuntime can find.
func (m *Manager) failRuntimeSessions(source *liveRuntime) {
	m.lifecycleMu.Lock()
	m.mu.RLock()
	current := m.runtimes[source.value.ID()]
	m.mu.RUnlock()
	if current != source {
		m.lifecycleMu.Unlock()
		return
	}
	m.markRuntimeSessionsUnavailable(context.Background(), source.value.ID())
	m.lifecycleMu.Unlock()
	// Stop outside lifecycleMu: watchRuntime needs the lock to persist the
	// stopped sentinel. Do NOT removeRuntime — watchRuntime replaces the map
	// entry so RestartRuntime can find and restart it.
	m.stopRuntime(source)
}

func (m *Manager) isCurrent(runtime *liveRuntime) bool {
	m.mu.RLock()
	current := m.runtimes[runtime.value.ID()]
	m.mu.RUnlock()
	return current == runtime
}

func normalizeACPUpdate(raw json.RawMessage) (session.EventType, json.RawMessage, error) {
	var update struct {
		SessionUpdate string          `json:"sessionUpdate"`
		MessageID     string          `json:"messageId"`
		ToolCallID    string          `json:"toolCallId"`
		Title         *string         `json:"title"`
		Status        *string         `json:"status"`
		Content       json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(raw, &update); err != nil {
		return "", nil, fmt.Errorf("decode update: %w", err)
	}
	switch update.SessionUpdate {
	case "user_message_chunk", "agent_message_chunk":
		role := "agent"
		if update.SessionUpdate == "user_message_chunk" {
			role = "user"
		}
		text, err := updateText(update.Content)
		if err != nil {
			return "", nil, err
		}
		messageID := update.MessageID
		if messageID == "" {
			// ACP v1 messageId is optional; assign a collision-free key so the
			// chunk is retained as its own message rather than rejected.
			generated, genErr := domain.NewSessionID()
			if genErr != nil {
				return "", nil, fmt.Errorf("generate message id: %w", genErr)
			}
			messageID = generated.String()
		}
		payload, err := session.EncodePayload(map[string]string{
			"id":      messageID,
			"role":    role,
			"content": text,
		})
		return session.EventMessage, payload, err
	case "tool_call":
		title := ""
		if update.Title != nil {
			title = *update.Title
		}
		status := "pending"
		if update.Status != nil && *update.Status != "" {
			status = *update.Status
		}
		payload, err := session.EncodePayload(map[string]string{
			"id":     update.ToolCallID,
			"title":  title,
			"status": status,
		})
		return session.EventTool, payload, err
	case "tool_call_update":
		// Presence-aware: Title/Status are *string so an explicit empty string
		// ("title": "") patches to empty, while absent/null leaves the field
		// untouched (nil pointer → omitted from the patch payload).
		if update.Status != nil && *update.Status == "" {
			return "", nil, fmt.Errorf("%w: tool status must not be empty", domain.ErrInvalidStatus)
		}
		patch := struct {
			ID     string  `json:"id"`
			Title  *string `json:"title,omitempty"`
			Status *string `json:"status,omitempty"`
		}{ID: update.ToolCallID, Title: update.Title, Status: update.Status}
		payload, err := session.EncodePayload(patch)
		return session.EventToolPatch, payload, err
	default:
		return "", nil, fmt.Errorf("%w: ACP session update %q", domain.ErrUnsupported, update.SessionUpdate)
	}
}

func updateText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, nil
	}
	var content struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &content); err != nil {
		return "", fmt.Errorf("decode update content: %w", err)
	}
	if content.Type != "text" {
		return "", fmt.Errorf("%w: ACP content type %q", domain.ErrUnsupported, content.Type)
	}
	return content.Text, nil
}
