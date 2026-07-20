package domain

import (
	"path/filepath"
	"strings"
	"time"
)

type Capabilities struct {
	LoadSession bool `json:"loadSession"`
	List        bool `json:"list"`
	Resume      bool `json:"resume"`
	Close       bool `json:"close"`
	Delete      bool `json:"delete"`
}

type Workspace struct {
	id        WorkspaceID
	rootPath  string
	createdAt time.Time
	updatedAt time.Time
}

type Runtime struct {
	id           RuntimeID
	command      string
	args         []string
	status       RuntimeStatus
	generation   uint64
	capabilities Capabilities
	createdAt    time.Time
	updatedAt    time.Time
}

type Session struct {
	id           SessionID
	workspaceID  WorkspaceID
	runtimeID    RuntimeID
	acpSessionID ACPSessionID
	status       SessionStatus
	revision     uint64
	createdAt    time.Time
	updatedAt    time.Time
}

type Command struct {
	id             CommandID
	sessionID      SessionID
	kind           CommandKind
	status         CommandStatus
	idempotencyKey string
	requestHash    string
	createdAt      time.Time
	updatedAt      time.Time
}

func NewWorkspace(id WorkspaceID, rootPath string, createdAt, updatedAt time.Time) (Workspace, error) {
	if _, err := parseWorkspaceID(id.String()); err != nil {
		return Workspace{}, err
	}
	if strings.TrimSpace(rootPath) == "" || !filepath.IsAbs(rootPath) {
		return Workspace{}, invalid("workspace root path", rootPath, "must be an absolute path", ErrInvalidWorkspace)
	}
	if err := validTimes(createdAt, updatedAt); err != nil {
		return Workspace{}, err
	}
	return Workspace{id: id, rootPath: filepath.Clean(rootPath), createdAt: createdAt, updatedAt: updatedAt}, nil
}

func NewRuntime(id RuntimeID, command string, args []string, status RuntimeStatus, generation uint64, createdAt, updatedAt time.Time) (Runtime, error) {
	if _, err := parseRuntimeID(id.String()); err != nil {
		return Runtime{}, err
	}
	if strings.TrimSpace(command) == "" {
		return Runtime{}, invalid("runtime command", command, "must not be blank", ErrInvalidRuntime)
	}
	if _, err := ParseRuntimeStatus(status.String()); err != nil {
		return Runtime{}, err
	}
	if err := validTimes(createdAt, updatedAt); err != nil {
		return Runtime{}, err
	}
	return Runtime{id: id, command: command, args: append([]string(nil), args...), status: status, generation: generation, createdAt: createdAt, updatedAt: updatedAt}, nil
}

func NewSession(id SessionID, workspaceID WorkspaceID, runtimeID RuntimeID, acpSessionID ACPSessionID, status SessionStatus, revision uint64, createdAt, updatedAt time.Time) (Session, error) {
	if _, err := parseSessionID(id.String()); err != nil {
		return Session{}, err
	}
	if _, err := parseWorkspaceID(workspaceID.String()); err != nil {
		return Session{}, err
	}
	if _, err := parseRuntimeID(runtimeID.String()); err != nil {
		return Session{}, err
	}
	if _, err := ParseACPSessionID(acpSessionID.String()); err != nil {
		return Session{}, err
	}
	if _, err := ParseSessionStatus(status.String()); err != nil {
		return Session{}, err
	}
	if err := validTimes(createdAt, updatedAt); err != nil {
		return Session{}, err
	}
	return Session{id: id, workspaceID: workspaceID, runtimeID: runtimeID, acpSessionID: acpSessionID, status: status, revision: revision, createdAt: createdAt, updatedAt: updatedAt}, nil
}

func NewCommand(id CommandID, sessionID SessionID, kind CommandKind, status CommandStatus, idempotencyKey, requestHash string, createdAt, updatedAt time.Time) (Command, error) {
	if _, err := parseCommandID(id.String()); err != nil {
		return Command{}, err
	}
	if _, err := parseSessionID(sessionID.String()); err != nil {
		return Command{}, err
	}
	if _, err := ParseCommandKind(kind.String()); err != nil {
		return Command{}, err
	}
	if _, err := ParseCommandStatus(status.String()); err != nil {
		return Command{}, err
	}
	if strings.TrimSpace(idempotencyKey) == "" || strings.TrimSpace(requestHash) == "" {
		return Command{}, invalid("command", "", "idempotency key and request hash are required", ErrInvalidCommand)
	}
	if err := validTimes(createdAt, updatedAt); err != nil {
		return Command{}, err
	}
	return Command{id: id, sessionID: sessionID, kind: kind, status: status, idempotencyKey: idempotencyKey, requestHash: requestHash, createdAt: createdAt, updatedAt: updatedAt}, nil
}

func (w Workspace) ID() WorkspaceID          { return w.id }
func (w Workspace) RootPath() string         { return w.rootPath }
func (w Workspace) CreatedAt() time.Time     { return w.createdAt }
func (w Workspace) UpdatedAt() time.Time     { return w.updatedAt }
func (r Runtime) ID() RuntimeID              { return r.id }
func (r Runtime) Command() string            { return r.command }
func (r Runtime) Args() []string             { return append([]string(nil), r.args...) }
func (r Runtime) Status() RuntimeStatus      { return r.status }
func (r Runtime) Generation() uint64         { return r.generation }
func (r Runtime) Capabilities() Capabilities { return r.capabilities }
func (r Runtime) CreatedAt() time.Time       { return r.createdAt }
func (r Runtime) UpdatedAt() time.Time       { return r.updatedAt }
func (s Session) ID() SessionID              { return s.id }
func (s Session) WorkspaceID() WorkspaceID   { return s.workspaceID }
func (s Session) RuntimeID() RuntimeID       { return s.runtimeID }
func (s Session) ACPSessionID() ACPSessionID { return s.acpSessionID }
func (s Session) Status() SessionStatus      { return s.status }
func (s Session) Revision() uint64           { return s.revision }
func (s Session) CreatedAt() time.Time       { return s.createdAt }
func (s Session) UpdatedAt() time.Time       { return s.updatedAt }
func (c Command) ID() CommandID              { return c.id }
func (c Command) SessionID() SessionID       { return c.sessionID }
func (c Command) Kind() CommandKind          { return c.kind }
func (c Command) Status() CommandStatus      { return c.status }
func (c Command) IdempotencyKey() string     { return c.idempotencyKey }
func (c Command) RequestHash() string        { return c.requestHash }
func (c Command) CreatedAt() time.Time       { return c.createdAt }
func (c Command) UpdatedAt() time.Time       { return c.updatedAt }

func (w Workspace) WithRootPath(rootPath string, updatedAt time.Time) (Workspace, error) {
	return NewWorkspace(w.id, rootPath, w.createdAt, updatedAt)
}

func (r Runtime) WithStatus(status RuntimeStatus, updatedAt time.Time) (Runtime, error) {
	updated, err := NewRuntime(r.id, r.command, r.args, status, r.generation, r.createdAt, updatedAt)
	if err != nil {
		return Runtime{}, err
	}
	updated.capabilities = r.capabilities
	return updated, nil
}

func (r Runtime) WithCapabilities(capabilities Capabilities, updatedAt time.Time) (Runtime, error) {
	updated, err := r.WithStatus(r.status, updatedAt)
	if err != nil {
		return Runtime{}, err
	}
	updated.capabilities = capabilities
	return updated, nil
}

func (r Runtime) WithGeneration(generation uint64, updatedAt time.Time) (Runtime, error) {
	updated, err := NewRuntime(r.id, r.command, r.args, r.status, generation, r.createdAt, updatedAt)
	if err != nil {
		return Runtime{}, err
	}
	updated.capabilities = r.capabilities
	return updated, nil
}

func (s Session) WithStatus(status SessionStatus, updatedAt time.Time) (Session, error) {
	return NewSession(s.id, s.workspaceID, s.runtimeID, s.acpSessionID, status, s.revision, s.createdAt, updatedAt)
}

func (s Session) WithRevision(revision uint64, updatedAt time.Time) (Session, error) {
	return NewSession(s.id, s.workspaceID, s.runtimeID, s.acpSessionID, s.status, revision, s.createdAt, updatedAt)
}

func (c Command) WithStatus(status CommandStatus, updatedAt time.Time) (Command, error) {
	return NewCommand(c.id, c.sessionID, c.kind, status, c.idempotencyKey, c.requestHash, c.createdAt, updatedAt)
}

func validTimes(createdAt, updatedAt time.Time) error {
	if createdAt.IsZero() || updatedAt.IsZero() || updatedAt.Before(createdAt) {
		return invalid("timestamps", "", "must be non-zero and ordered", ErrInvalidTimestamp)
	}
	return nil
}
