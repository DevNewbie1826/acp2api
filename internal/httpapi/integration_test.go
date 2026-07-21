package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"acp2api/internal/bridge"
	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/httpapi"
	"acp2api/internal/session"
	"acp2api/internal/store"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestPromptAPIStreamsDurableEvents(t *testing.T) {
	fake := buildFakeAgent(t)
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	manager := bridge.NewManager(database, clock.FixedClock{Time: now}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)
	server := httptest.NewServer(httpapi.NewServer(manager, nil).Handler())
	t.Cleanup(server.Close)

	workspace := postJSON(t, server.URL+"/v1/workspaces", map[string]any{"rootPath": t.TempDir()}, "")
	runtime := postJSON(t, server.URL+"/v1/runtimes", map[string]any{"command": fake, "args": []string{}}, "")
	created := postJSON(t, server.URL+"/v1/sessions", map[string]any{
		"workspaceId": workspace["id"],
		"runtimeId":   runtime["id"],
	}, "")
	sessionID, err := domain.ParseSessionID(created["id"].(string))
	if err != nil {
		t.Fatalf("parse session ID: %v", err)
	}

	events, unsubscribe, err := manager.Subscribe(sessionID)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsubscribe()
	prompt := postJSON(t, server.URL+"/v1/sessions/"+sessionID.String()+"/prompts", map[string]any{"text": "integration hello"}, "request-1")
	if prompt["commandId"] == "" {
		t.Fatalf("prompt response = %#v", prompt)
	}
	awaitTerminalEvents(t, events)

	response, err := http.Get(server.URL + "/v1/sessions/" + sessionID.String())
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("get session status = %d, body = %s", response.StatusCode, body)
	}
	var snapshot map[string]any
	if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	projection := snapshot["projection"].(map[string]any)
	messages := projection["messages"].([]any)
	if len(messages) != 2 {
		t.Fatalf("messages = %#v", messages)
	}
}

func buildFakeAgent(t *testing.T) string {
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

func postJSON(t *testing.T, url string, value any, idempotencyKey string) map[string]any {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	request, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		request.Header.Set("Idempotency-Key", idempotencyKey)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("status = %d, body = %s", response.StatusCode, body)
	}
	var decoded map[string]any
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return decoded
}

func awaitTerminalEvents(t *testing.T, events <-chan session.Event) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	seenMessage := false
	for {
		select {
		case event := <-events:
			if event.Type == session.EventMessage {
				seenMessage = true
			}
			if event.Type == session.EventTurn && bytes.Contains(event.Payload, []byte(`"completed"`)) {
				if !seenMessage {
					t.Fatal("turn completed before messages")
				}
				return
			}
		case <-deadline.C:
			t.Fatal("timed out waiting for terminal prompt event")
		}
	}
}
