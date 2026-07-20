package domain_test

import (
	"testing"
	"time"

	"acp2api/internal/domain"
)

func TestDomainValuesReturnUpdatedCopies(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	updatedAt := createdAt.Add(time.Minute)
	workspace := newWorkspace(t, createdAt)

	moved, err := workspace.WithRootPath("/work/renamed", updatedAt)
	if err != nil {
		t.Fatalf("move workspace: %v", err)
	}
	if workspace.RootPath() != "/work/project" || moved.RootPath() != "/work/renamed" {
		t.Fatalf("workspace copies = (%q, %q)", workspace.RootPath(), moved.RootPath())
	}

	runtime := newRuntime(t, createdAt)
	running, err := runtime.WithStatus(domain.RuntimeStatusRunning, updatedAt)
	if err != nil {
		t.Fatalf("run runtime: %v", err)
	}
	if runtime.Status() != domain.RuntimeStatusStarting || running.Status() != domain.RuntimeStatusRunning {
		t.Fatalf("runtime status copies = (%q, %q)", runtime.Status(), running.Status())
	}

	session := newSession(t, createdAt)
	active, err := session.WithStatus(domain.SessionStatusActive, updatedAt)
	if err != nil {
		t.Fatalf("activate session: %v", err)
	}
	if session.Status() != domain.SessionStatusCreating || active.Status() != domain.SessionStatusActive {
		t.Fatalf("session status copies = (%q, %q)", session.Status(), active.Status())
	}

	command := newCommand(t, createdAt)
	succeeded, err := command.WithStatus(domain.CommandStatusSucceeded, updatedAt)
	if err != nil {
		t.Fatalf("complete command: %v", err)
	}
	if command.Status() != domain.CommandStatusQueued || succeeded.Status() != domain.CommandStatusSucceeded {
		t.Fatalf("command status copies = (%q, %q)", command.Status(), succeeded.Status())
	}
}

func newWorkspace(t *testing.T, now time.Time) domain.Workspace {
	t.Helper()
	workspace, err := domain.NewWorkspace(mustWorkspaceID(t), "/work/project", now, now)
	if err != nil {
		t.Fatalf("new workspace: %v", err)
	}
	return workspace
}

func newRuntime(t *testing.T, now time.Time) domain.Runtime {
	t.Helper()
	runtime, err := domain.NewRuntime(
		mustRuntimeID(t),
		"/usr/local/bin/fakeacp",
		[]string{"--stdio"},
		domain.RuntimeStatusStarting,
		0,
		now,
		now,
	)
	if err != nil {
		t.Fatalf("new runtime: %v", err)
	}
	return runtime
}

func newSession(t *testing.T, now time.Time) domain.Session {
	t.Helper()
	session, err := domain.NewSession(
		mustSessionID(t),
		mustWorkspaceID(t),
		mustRuntimeID(t),
		mustACPSessionID(t),
		domain.SessionStatusCreating,
		0,
		now,
		now,
	)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	return session
}

func newCommand(t *testing.T, now time.Time) domain.Command {
	t.Helper()
	command, err := domain.NewCommand(
		mustCommandID(t),
		mustSessionID(t),
		domain.CommandKindPrompt,
		domain.CommandStatusQueued,
		"request-1",
		"hash-1",
		now,
		now,
	)
	if err != nil {
		t.Fatalf("new command: %v", err)
	}
	return command
}
