package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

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
			m.flushPendingIfMapped(context.Background(), runtime.value.ID(), acpSessionID)
		} else {
			m.logger.Error("find bridge session for ACP update", "error", err)
		}
		return
	}
	m.recordMappedACPUpdate(runtime.value.ID(), value, params.Update)
}

func (m *Manager) recordMappedACPUpdate(runtimeID domain.RuntimeID, value domain.Session, update json.RawMessage) {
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
			go func() {
				m.markRuntimeSessionsUnavailable(context.Background(), runtimeID)
				m.stopLiveRuntime(runtimeID)
			}()
		} else if !errors.Is(err, domain.ErrDeleted) {
			m.logger.Error("persist ACP update", "session_id", value.ID(), "error", err)
		}
		return
	}
	m.hub.Publish(value.ID(), event)
}

func (m *Manager) stopLiveRuntime(id domain.RuntimeID) {
	m.mu.RLock()
	runtime := m.runtimes[id]
	m.mu.RUnlock()
	if runtime != nil {
		m.stopRuntime(runtime)
	}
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
		Title         string          `json:"title"`
		Status        string          `json:"status"`
		Content       json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(raw, &update); err != nil {
		return "", nil, fmt.Errorf("decode update: %w", err)
	}
	switch {
	case strings.Contains(update.SessionUpdate, "message"):
		role := "agent"
		if strings.HasPrefix(update.SessionUpdate, "user") {
			role = "user"
		}
		text, err := updateText(update.Content)
		if err != nil {
			return "", nil, err
		}
		payload, err := session.EncodePayload(map[string]string{
			"id":      update.MessageID,
			"role":    role,
			"content": text,
		})
		return session.EventMessage, payload, err
	case strings.Contains(update.SessionUpdate, "tool_call"):
		status := update.Status
		if status == "" {
			status = "pending"
		}
		payload, err := session.EncodePayload(map[string]string{
			"id":     update.ToolCallID,
			"title":  update.Title,
			"status": status,
		})
		return session.EventTool, payload, err
	default:
		payload, err := session.EncodePayload(map[string]string{"status": update.SessionUpdate})
		return session.EventRuntime, payload, err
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
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &content); err != nil {
		return "", fmt.Errorf("decode update content: %w", err)
	}
	return content.Text, nil
}
