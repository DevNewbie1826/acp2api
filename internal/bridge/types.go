package bridge

import (
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

type CreateRuntime struct {
	Command string
	Args    []string
}

type CreateSession struct {
	RuntimeID   domain.RuntimeID
	WorkspaceID domain.WorkspaceID
}

type PromptResult struct {
	CommandID domain.CommandID
	Existing  bool
}

type Snapshot struct {
	Session    domain.Session     `json:"session"`
	Projection session.Projection `json:"projection"`
}

type Clock interface {
	Now() time.Time
}
