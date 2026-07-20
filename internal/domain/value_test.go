package domain_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"acp2api/internal/domain"
)

func TestStatusParsers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		parse   func(string) (string, error)
		raw     string
		wantErr bool
	}{
		{
			name: "runtime accepts running",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseRuntimeStatus(raw)
				return status.String(), err
			},
			raw: string(domain.RuntimeStatusRunning),
		},
		{
			name: "session accepts active",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseSessionStatus(raw)
				return status.String(), err
			},
			raw: string(domain.SessionStatusActive),
		},
		{
			name: "command accepts succeeded",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseCommandStatus(raw)
				return status.String(), err
			},
			raw: string(domain.CommandStatusSucceeded),
		},
		{
			name: "runtime rejects unknown status",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseRuntimeStatus(raw)
				return status.String(), err
			},
			raw:     "unknown",
			wantErr: true,
		},
		{
			name: "session rejects empty status",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseSessionStatus(raw)
				return status.String(), err
			},
			wantErr: true,
		},
		{
			name: "command rejects unknown status",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseCommandStatus(raw)
				return status.String(), err
			},
			raw:     "pending",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.parse(tt.raw)

			if tt.wantErr {
				if !errors.Is(err, domain.ErrInvalidStatus) {
					t.Fatalf("error = %v, want errors.Is(..., ErrInvalidStatus)", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if got != tt.raw {
				t.Errorf("status = %q, want %q", got, tt.raw)
			}
		})
	}
}

func TestDomainValuesReturnUpdatedCopies(t *testing.T) {
	t.Parallel()

	workspaceID := mustWorkspaceID(t)
	runtimeID := mustRuntimeID(t)
	sessionID := mustSessionID(t)
	commandID := mustCommandID(t)
	acpSessionID := mustACPSessionID(t)
	createdAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	updatedAt := createdAt.Add(time.Minute)

	workspace, err := domain.NewWorkspace(workspaceID, "/work/project", createdAt, createdAt)
	if err != nil {
		t.Fatalf("new workspace: %v", err)
	}
	movedWorkspace, err := workspace.WithRootPath("/work/renamed", updatedAt)
	if err != nil {
		t.Fatalf("update workspace: %v", err)
	}
	if workspace.RootPath() != "/work/project" {
		t.Errorf("original workspace path = %q, want %q", workspace.RootPath(), "/work/project")
	}
	if movedWorkspace.RootPath() != "/work/renamed" {
		t.Errorf("updated workspace path = %q, want %q", movedWorkspace.RootPath(), "/work/renamed")
	}

	runtime, err := domain.NewRuntime(
		runtimeID,
		"/usr/local/bin/fakeacp",
		[]string{"--stdio"},
		domain.RuntimeStatusStarting,
		0,
		createdAt,
		createdAt,
	)
	if err != nil {
		t.Fatalf("new runtime: %v", err)
	}
	runningRuntime, err := runtime.WithStatus(domain.RuntimeStatusRunning, updatedAt)
	if err != nil {
		t.Fatalf("update runtime: %v", err)
	}
	if runtime.Status() != domain.RuntimeStatusStarting {
		t.Errorf("original runtime status = %q, want %q", runtime.Status(), domain.RuntimeStatusStarting)
	}
	if runningRuntime.Status() != domain.RuntimeStatusRunning {
		t.Errorf("updated runtime status = %q, want %q", runningRuntime.Status(), domain.RuntimeStatusRunning)
	}

	session, err := domain.NewSession(
		sessionID,
		workspaceID,
		runtimeID,
		acpSessionID,
		domain.SessionStatusCreating,
		0,
		createdAt,
		createdAt,
	)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	activeSession, err := session.WithStatus(domain.SessionStatusActive, updatedAt)
	if err != nil {
		t.Fatalf("update session: %v", err)
	}
	if session.Status() != domain.SessionStatusCreating {
		t.Errorf("original session status = %q, want %q", session.Status(), domain.SessionStatusCreating)
	}
	if activeSession.Status() != domain.SessionStatusActive {
		t.Errorf("updated session status = %q, want %q", activeSession.Status(), domain.SessionStatusActive)
	}

	command, err := domain.NewCommand(
		commandID,
		sessionID,
		domain.CommandKindPrompt,
		domain.CommandStatusQueued,
		"request-1",
		"hash-1",
		createdAt,
		createdAt,
	)
	if err != nil {
		t.Fatalf("new command: %v", err)
	}
	completedCommand, err := command.WithStatus(domain.CommandStatusSucceeded, updatedAt)
	if err != nil {
		t.Fatalf("update command: %v", err)
	}
	if command.Status() != domain.CommandStatusQueued {
		t.Errorf("original command status = %q, want %q", command.Status(), domain.CommandStatusQueued)
	}
	if completedCommand.Status() != domain.CommandStatusSucceeded {
		t.Errorf("updated command status = %q, want %q", completedCommand.Status(), domain.CommandStatusSucceeded)
	}
}

func TestDomainValuesRejectInvalidInput(t *testing.T) {
	t.Parallel()

	workspaceID := mustWorkspaceID(t)
	runtimeID := mustRuntimeID(t)
	sessionID := mustSessionID(t)
	commandID := mustCommandID(t)
	createdAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)

	tests := []struct {
		name    string
		build   func() error
		wantErr error
	}{
		{
			name: "workspace rejects blank root path",
			build: func() error {
				_, err := domain.NewWorkspace(workspaceID, "  ", createdAt, createdAt)
				return err
			},
			wantErr: domain.ErrInvalidWorkspace,
		},
		{
			name: "runtime rejects invalid status",
			build: func() error {
				_, err := domain.NewRuntime(
					runtimeID,
					"fakeacp",
					nil,
					domain.RuntimeStatus("unknown"),
					0,
					createdAt,
					createdAt,
				)
				return err
			},
			wantErr: domain.ErrInvalidStatus,
		},
		{
			name: "session rejects invalid ACP session identifier",
			build: func() error {
				_, err := domain.NewSession(
					sessionID,
					workspaceID,
					runtimeID,
					domain.ACPSessionID("not valid"),
					domain.SessionStatusCreating,
					0,
					createdAt,
					createdAt,
				)
				return err
			},
			wantErr: domain.ErrInvalidID,
		},
		{
			name: "command rejects timestamps out of order",
			build: func() error {
				_, err := domain.NewCommand(
					commandID,
					sessionID,
					domain.CommandKindPrompt,
					domain.CommandStatusQueued,
					"request-1",
					"hash-1",
					createdAt,
					createdAt.Add(-time.Second),
				)
				return err
			},
			wantErr: domain.ErrInvalidTimestamp,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.build()
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("error = %v, want errors.Is(..., %v)", err, tt.wantErr)
			}
		})
	}
}

func mustWorkspaceID(t *testing.T) domain.WorkspaceID {
	t.Helper()
	id, err := domain.ParseWorkspaceID("ws_" + strings.Repeat("a", 32))
	if err != nil {
		t.Fatalf("parse workspace ID: %v", err)
	}
	return id
}

func mustRuntimeID(t *testing.T) domain.RuntimeID {
	t.Helper()
	id, err := domain.ParseRuntimeID("rt_" + strings.Repeat("b", 32))
	if err != nil {
		t.Fatalf("parse runtime ID: %v", err)
	}
	return id
}

func mustSessionID(t *testing.T) domain.SessionID {
	t.Helper()
	id, err := domain.ParseSessionID("ses_" + strings.Repeat("c", 32))
	if err != nil {
		t.Fatalf("parse session ID: %v", err)
	}
	return id
}

func mustCommandID(t *testing.T) domain.CommandID {
	t.Helper()
	id, err := domain.ParseCommandID("cmd_" + strings.Repeat("d", 32))
	if err != nil {
		t.Fatalf("parse command ID: %v", err)
	}
	return id
}

func mustACPSessionID(t *testing.T) domain.ACPSessionID {
	t.Helper()
	id, err := domain.ParseACPSessionID("agent-session:42")
	if err != nil {
		t.Fatalf("parse ACP session ID: %v", err)
	}
	return id
}
