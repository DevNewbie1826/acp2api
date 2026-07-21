package bridge

import (
	"os/exec"
	"path/filepath"
	"runtime"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func newTestManager(t *testing.T) (*Manager, *store.Store, time.Time) {
	t.Helper()
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	manager := NewManager(database, clock.FixedClock{Time: now}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)
	return manager, database, now
}

// seedSession creates a workspace, runtime, and live session directly in the
// store, returning the session.
func seedSession(t *testing.T, database *store.Store, now time.Time, status domain.SessionStatus) domain.Session {
	t.Helper()
	ctx := context.Background()
	workspaceID := mustParse(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("a", 32))
	workspace, err := domain.NewWorkspace(workspaceID, "/work", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	runtimeID := mustParse(t, domain.ParseRuntimeID, "rt_"+strings.Repeat("b", 32))
	runtime, err := domain.NewRuntime(runtimeID, "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	sessionID := mustParse(t, domain.ParseSessionID, "ses_"+strings.Repeat("c", 32))
	acpID := mustParse(t, domain.ParseACPSessionID, "acp_"+strings.Repeat("d", 32))
	value, err := domain.NewSession(sessionID, workspaceID, runtimeID, acpID, status, 0, now, now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	projection := session.EmptyProjection()
	projection.Status = status.String()
	if err := database.CreateSession(ctx, value, projection); err != nil {
		t.Fatalf("create session: %v", err)
	}
	return value
}

// seedRuntimeValue builds a ready runtime domain value for a given ID.
func seedRuntimeValue(t *testing.T, id domain.RuntimeID, now time.Time) domain.Runtime {
	t.Helper()
	value, err := domain.NewRuntime(id, "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	return value
}

func mustParse[T ~string](t *testing.T, parse func(string) (T, error), raw string) T {
	t.Helper()
	id, err := parse(raw)
	if err != nil {
		t.Fatalf("parse id %q: %v", raw, err)
	}
	return id
}

// buildFakeAgentBinary compiles cmd/fakeacp into a temp binary for live
// integration tests.
func buildFakeAgentBinary(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate test file")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
	binary := filepath.Join(t.TempDir(), "fakeacp")
	command := exec.Command("go", "build", "-o", binary, "./cmd/fakeacp")
	command.Dir = root
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build fake agent: %v\n%s", err, output)
	}
	return binary
}
