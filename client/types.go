package client

import (
	"encoding/json"
	"time"
)

// Workspace is a project root registered with the server.
type Workspace struct {
	ID        string    `json:"id"`
	RootPath  string    `json:"rootPath"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// Capabilities reports which session operations a runtime supports.
type Capabilities struct {
	LoadSession bool `json:"loadSession"`
	List        bool `json:"list"`
	Resume      bool `json:"resume"`
	Close       bool `json:"close"`
	Delete      bool `json:"delete"`
}

// Runtime is a managed agent process and its current state.
type Runtime struct {
	ID           string       `json:"id"`
	Command      string       `json:"command"`
	Args         []string     `json:"args"`
	Status       string       `json:"status"`
	Generation   uint64       `json:"generation"`
	Capabilities Capabilities `json:"capabilities"`
	CreatedAt    time.Time    `json:"createdAt"`
	UpdatedAt    time.Time    `json:"updatedAt"`
}

// Message is a single conversation message within a projection.
type Message struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Tool is a tool invocation tracked in a projection.
type Tool struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"`
}

// Projection is the accumulated session state at a given revision.
type Projection struct {
	Revision uint64          `json:"revision"`
	Status   string          `json:"status"`
	Turn     string          `json:"turn"`
	Messages []Message       `json:"messages"`
	Tools    map[string]Tool `json:"tools"`
	Deleted  bool            `json:"deleted"`
}

// Session is an agent conversation bound to a runtime and workspace.
type Session struct {
	ID          string     `json:"id"`
	WorkspaceID string     `json:"workspaceId"`
	RuntimeID   string     `json:"runtimeId"`
	Status      string     `json:"status"`
	Revision    uint64     `json:"revision"`
	Projection  Projection `json:"projection"`
	CreatedAt   time.Time  `json:"createdAt"`
	UpdatedAt   time.Time  `json:"updatedAt"`
}

// Event is an incremental session update delivered over the SSE stream.
type Event struct {
	Revision uint64          `json:"revision"`
	Type     string          `json:"type"`
	Payload  json.RawMessage `json:"payload"`
}

// SessionFilter narrows ListSessions by workspace and/or runtime.
type SessionFilter struct {
	WorkspaceID string // optional, sent as workspaceId query param when non-empty
	RuntimeID   string // optional, sent as runtimeId query param when non-empty
}

// PromptResult is the response to submitting a prompt.
type PromptResult struct {
	CommandID string `json:"commandId"`
	Existing  bool   `json:"existing"`
}
