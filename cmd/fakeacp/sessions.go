package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
)

func (s *server) newSession(request request) {
	var params struct {
		CWD string `json:"cwd"`
	}
	if !s.decodeParams(request, &params) {
		return
	}
	if params.CWD == "" {
		s.respondError(request.ID, -32602, "cwd is required")
		return
	}
	s.mu.Lock()
	var id string
	for {
		s.nextID++
		id = fmt.Sprintf("fake-%d-%d", os.Getpid(), s.nextID)
		if _, exists := s.sessions[id]; !exists {
			break
		}
	}
	s.sessions[id] = &fakeSession{id: id, cwd: params.CWD}
	s.mu.Unlock()
	s.respond(request.ID, map[string]string{"sessionId": id})
}

func (s *server) listSessions(request request) {
	var params struct {
		CWD string `json:"cwd"`
	}
	if len(request.Params) > 0 && !s.decodeParams(request, &params) {
		return
	}
	s.mu.Lock()
	sessions := make([]map[string]string, 0, len(s.sessions))
	for _, session := range s.sessions {
		if !session.deleted && (params.CWD == "" || session.cwd == params.CWD) {
			sessions = append(sessions, map[string]string{"sessionId": session.id, "cwd": session.cwd})
		}
	}
	s.mu.Unlock()
	sort.Slice(sessions, func(left, right int) bool {
		return sessions[left]["sessionId"] < sessions[right]["sessionId"]
	})
	s.respond(request.ID, map[string]any{"sessions": sessions})
}

func (s *server) loadSession(request request) {
	var params struct {
		SessionID string `json:"sessionId"`
		CWD       string `json:"cwd"`
	}
	if !s.decodeParams(request, &params) {
		return
	}
	if params.SessionID == "" || params.CWD == "" {
		s.respondError(request.ID, -32602, "sessionId and cwd are required")
		return
	}
	s.mu.Lock()
	session := s.sessions[params.SessionID]
	if session != nil && session.deleted {
		s.mu.Unlock()
		s.respondError(request.ID, -32004, "session not found")
		return
	}
	if session == nil {
		session = &fakeSession{id: params.SessionID, cwd: params.CWD}
		s.sessions[params.SessionID] = session
	}
	messages := append([]fakeMessage(nil), session.messages...)
	s.mu.Unlock()
	for _, message := range messages {
		s.update(params.SessionID, map[string]any{
			"sessionUpdate": message.role + "_message_chunk",
			"messageId":     message.id,
			"content":       map[string]string{"type": "text", "text": message.content},
		})
	}
	s.respond(request.ID, map[string]any{})
}

func (s *server) prompt(request request) {
	var params struct {
		SessionID string `json:"sessionId"`
		Prompt    []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"prompt"`
	}
	if !s.decodeParams(request, &params) {
		return
	}
	var builder strings.Builder
	for _, block := range params.Prompt {
		if block.Type == "text" {
			builder.WriteString(block.Text)
		}
	}
	text := builder.String()

	s.mu.Lock()
	session := s.sessions[params.SessionID]
	if session == nil || session.deleted {
		s.mu.Unlock()
		s.respondError(request.ID, -32004, "session not found")
		return
	}
	if session.active != nil {
		s.mu.Unlock()
		s.respondError(request.ID, -32009, "session busy")
		return
	}
	s.nextID++
	userMessage := fakeMessage{id: fmt.Sprintf("user-%d", s.nextID), role: "user", content: text}
	session.messages = append(session.messages, userMessage)
	active := &activePrompt{cancel: make(chan struct{})}
	session.active = active
	s.mu.Unlock()

	go s.runPrompt(request.ID, session, userMessage, active, strings.Contains(text, "slow"), strings.Contains(text, "fail"))
}

func (s *server) runPrompt(id json.RawMessage, session *fakeSession, userMessage fakeMessage, active *activePrompt, slow, fail bool) {
	defer s.clearActive(session, active)
	s.update(session.id, map[string]any{
		"sessionUpdate": "user_message_chunk",
		"messageId":     userMessage.id,
		"content":       map[string]string{"type": "text", "text": userMessage.content},
	})
	if fail {
		s.respondError(id, -32000, "fake prompt failure")
		return
	}
	if slow {
		<-active.cancel
		s.respond(id, map[string]string{"stopReason": "cancelled"})
		return
	}

	s.nextMessage(session, userMessage.content)
	s.update(session.id, map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "tool-1",
		"title":         "fake tool",
		"status":        "pending",
	})
	s.update(session.id, map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tool-1",
		"status":        "completed",
	})
	s.respond(id, map[string]string{"stopReason": "end_turn"})
}

func (s *server) nextMessage(session *fakeSession, prompt string) {
	s.mu.Lock()
	s.nextID++
	message := fakeMessage{id: fmt.Sprintf("agent-%d", s.nextID), role: "agent", content: "echo: " + prompt}
	session.messages = append(session.messages, message)
	s.mu.Unlock()
	s.update(session.id, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"messageId":     message.id,
		"content":       map[string]string{"type": "text", "text": message.content},
	})
}

func (s *server) cancel(request request) {
	var params struct {
		SessionID string `json:"sessionId"`
	}
	if !s.decodeParams(request, &params) {
		return
	}
	s.mu.Lock()
	session := s.sessions[params.SessionID]
	if session != nil && session.active != nil {
		session.active.stop()
	}
	s.mu.Unlock()
}

func (s *server) closeSession(request request) {
	session, ok := s.sessionFromRequest(request)
	if !ok {
		return
	}
	s.mu.Lock()
	if session.active != nil {
		session.active.stop()
	}
	s.mu.Unlock()
	s.respond(request.ID, map[string]any{})
}

func (s *server) deleteSession(request request) {
	session, ok := s.sessionFromRequest(request)
	if !ok {
		return
	}
	s.mu.Lock()
	if session.active != nil {
		session.active.stop()
	}
	session.deleted = true
	s.mu.Unlock()
	s.respond(request.ID, map[string]any{})
}

func (s *server) sessionFromRequest(request request) (*fakeSession, bool) {
	var params struct {
		SessionID string `json:"sessionId"`
	}
	if !s.decodeParams(request, &params) {
		return nil, false
	}
	s.mu.Lock()
	session := s.sessions[params.SessionID]
	s.mu.Unlock()
	if session == nil || session.deleted {
		s.respondError(request.ID, -32004, "session not found")
		return nil, false
	}
	return session, true
}

func (s *server) clearActive(session *fakeSession, active *activePrompt) {
	s.mu.Lock()
	if session.active == active {
		session.active = nil
	}
	s.mu.Unlock()
}
