package main

import (
	"encoding/json"
	"io"
	"sync"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type fakeSession struct {
	id       string
	cwd      string
	messages []fakeMessage
	active   *activePrompt
	deleted  bool
}

type fakeMessage struct {
	id      string
	role    string
	content string
}

type activePrompt struct {
	cancel chan struct{}
	once   sync.Once
}

func (p *activePrompt) stop() {
	p.once.Do(func() { close(p.cancel) })
}

type server struct {
	mu       sync.Mutex
	nextID   int
	sessions map[string]*fakeSession
	encoder  *json.Encoder
	writeMu  sync.Mutex
}

func newServer(writer io.Writer) *server {
	return &server{
		sessions: make(map[string]*fakeSession),
		encoder:  json.NewEncoder(writer),
	}
}

func (s *server) handle(request request) {
	switch request.Method {
	case "initialize":
		s.respond(request.ID, map[string]any{
			"protocolVersion": 1,
			"agentCapabilities": map[string]any{
				"loadSession": true,
				"sessionCapabilities": map[string]any{
					"list":   map[string]any{},
					"close":  map[string]any{},
					"delete": map[string]any{},
				},
			},
		})
	case "session/new":
		s.newSession(request)
	case "session/list":
		s.listSessions(request)
	case "session/load":
		s.loadSession(request)
	case "session/prompt":
		s.prompt(request)
	case "session/cancel":
		s.cancel(request)
	case "session/close":
		s.closeSession(request)
	case "session/delete":
		s.deleteSession(request)
	default:
		s.respondError(request.ID, -32601, "method not found")
	}
}

func (s *server) update(sessionID string, update map[string]any) {
	s.write(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params":  map[string]any{"sessionId": sessionID, "update": update},
	})
}

func (s *server) decodeParams(request request, target any) bool {
	if err := json.Unmarshal(request.Params, target); err != nil {
		s.respondError(request.ID, -32602, "invalid params")
		return false
	}
	return true
}

func (s *server) respond(id json.RawMessage, result any) {
	if len(id) == 0 {
		return
	}
	s.write(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "result": result})
}

func (s *server) respondError(id json.RawMessage, code int, message string) {
	if len(id) == 0 {
		return
	}
	s.write(map[string]any{
		"jsonrpc": "2.0",
		"id":      json.RawMessage(id),
		"error":   map[string]any{"code": code, "message": message},
	})
}

func (s *server) write(message any) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_ = s.encoder.Encode(message)
}
