package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"acp2api/internal/bridge"
	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

// waitForFrames polls the writer until at least n SSE frames are present.
func waitForFrames(t *testing.T, writer *syncBuffer, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if len(splitSSEFrames(writer.body())) >= n {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %d SSE frames", n)
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

// newFallbackTestServer builds a real store-backed server and seeds one live
// session at projection revision 0.
func newFallbackTestServer(t *testing.T) (*Server, *store.Store, domain.SessionID) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(ctx, ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	manager := bridge.NewManager(database, clock.FixedClock{Time: now}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)

	workspaceID := mustParseID(t, domain.ParseWorkspaceID, "ws_"+strings.Repeat("a", 32))
	workspace, err := domain.NewWorkspace(workspaceID, "/work", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	runtimeID := mustParseID(t, domain.ParseRuntimeID, "rt_"+strings.Repeat("b", 32))
	runtime, err := domain.NewRuntime(runtimeID, "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	sessionID := mustParseID(t, domain.ParseSessionID, "ses_"+strings.Repeat("c", 32))
	acpID := mustParseID(t, domain.ParseACPSessionID, "acp_"+strings.Repeat("d", 32))
	value, err := domain.NewSession(sessionID, workspaceID, runtimeID, acpID, domain.SessionStatusCreating, 0, now, now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := database.CreateSession(ctx, value, session.EmptyProjection()); err != nil {
		t.Fatalf("create session: %v", err)
	}

	return NewServer(manager, slog.New(slog.NewTextHandler(io.Discard, nil))), database, sessionID
}

func appendFallbackMessage(t *testing.T, database *store.Store, sessionID domain.SessionID, messageID string) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"id": messageID, "role": "user", "content": "hi"})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	if _, _, err := database.AppendEvent(context.Background(), sessionID, session.EventMessage, payload); err != nil {
		t.Fatalf("append event: %v", err)
	}
}

func mustParseID[T ~string](t *testing.T, parse func(string) (T, error), raw string) T {
	t.Helper()
	id, err := parse(raw)
	if err != nil {
		t.Fatalf("parse id %q: %v", raw, err)
	}
	return id
}

func splitSSEFrames(body string) []string {
	var frames []string
	for _, frame := range strings.Split(body, "\n\n") {
		if frame != "" {
			frames = append(frames, frame)
		}
	}
	return frames
}

// assertSnapshotRevision verifies a snapshot frame carries the given revision in
// both its SSE id line and its serialized projection payload.
func assertSnapshotRevision(t *testing.T, frame string, revision uint64) {
	t.Helper()
	lines := strings.Split(frame, "\n")
	if len(lines) < 3 {
		t.Fatalf("frame has %d lines, want >= 3: %q", len(lines), frame)
	}
	wantID := "id: " + strconv.FormatUint(revision, 10)
	if lines[0] != wantID {
		t.Fatalf("frame id line = %q, want %q", lines[0], wantID)
	}
	if lines[1] != "event: snapshot" {
		t.Fatalf("frame event line = %q, want %q", lines[1], "event: snapshot")
	}
	data, ok := strings.CutPrefix(lines[2], "data: ")
	if !ok {
		t.Fatalf("frame data line = %q, want data: prefix", lines[2])
	}
	var payload struct {
		Revision uint64 `json:"revision"`
	}
	if err := json.Unmarshal([]byte(data), &payload); err != nil {
		t.Fatalf("unmarshal snapshot data %q: %v", data, err)
	}
	if payload.Revision != revision {
		t.Fatalf("snapshot revision = %d, want %d", payload.Revision, revision)
	}
}
