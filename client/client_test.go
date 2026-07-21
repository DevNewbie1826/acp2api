package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"acp2api/client"
)

// recordedRequest is a single HTTP request captured by recordingServer.
type recordedRequest struct {
	Method string
	Path   string
	Query  url.Values
	Header http.Header
	Body   []byte
}

// recordingServer is an httptest server that records every request it receives
// and replies with a configurable handler (defaultRespond when nil).
type recordingServer struct {
	mu       sync.Mutex
	requests []recordedRequest
	server   *httptest.Server
	respond  func(w http.ResponseWriter, r *http.Request)
}

func newRecordingServer(t *testing.T, respond func(w http.ResponseWriter, r *http.Request)) *recordingServer {
	t.Helper()
	rs := &recordingServer{respond: respond}
	rs.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rs.mu.Lock()
		rs.requests = append(rs.requests, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.Query(),
			Header: r.Header.Clone(),
			Body:   body,
		})
		rs.mu.Unlock()
		if rs.respond != nil {
			rs.respond(w, r)
			return
		}
		defaultRespond(w, r)
	}))
	t.Cleanup(rs.server.Close)
	return rs
}

// last returns the most recently recorded request.
func (rs *recordingServer) last(t *testing.T) recordedRequest {
	t.Helper()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if len(rs.requests) == 0 {
		t.Fatal("no request recorded")
	}
	return rs.requests[len(rs.requests)-1]
}

// client builds a client pointed at the recording server.
func (rs *recordingServer) client(t *testing.T, opts ...client.Option) *client.Client {
	t.Helper()
	c, err := client.New(rs.server.URL, opts...)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return c
}

// defaultRespond replies 204 to deletes and session close, 200 {} to
// everything else — enough for every client decode target.
func defaultRespond(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete || strings.HasSuffix(r.URL.Path, "/close") {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{}`))
}

func TestDoDecodesErrorEnvelope(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"workspace ws1 not found"}}`))
	})
	c := rs.client(t)

	_, err := c.GetWorkspace(context.Background(), "ws1")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *client.APIError", err)
	}
	if apiErr.Status != http.StatusNotFound || apiErr.Code != "not_found" || apiErr.Message != "workspace ws1 not found" {
		t.Fatalf("apiErr = %#v", apiErr)
	}
	if !client.IsCode(err, "not_found") {
		t.Fatalf("IsCode(not_found) = false for %v", err)
	}
	if client.IsCode(err, "bad_request") {
		t.Fatalf("IsCode(bad_request) = true for %v", err)
	}
}

func TestMethodsAndPaths(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, nil)
	c := rs.client(t)
	ctx := context.Background()

	cases := []struct {
		name     string
		call     func() error
		method   string
		path     string
		wantBody map[string]any
	}{
		{"Health", func() error { return c.Health(ctx) }, http.MethodGet, "/healthz", nil},
		{"CreateWorkspace", func() error { _, err := c.CreateWorkspace(ctx, "/tmp/project"); return err }, http.MethodPost, "/v1/workspaces", map[string]any{"rootPath": "/tmp/project"}},
		{"ListWorkspaces", func() error { _, err := c.ListWorkspaces(ctx); return err }, http.MethodGet, "/v1/workspaces", nil},
		{"GetWorkspace", func() error { _, err := c.GetWorkspace(ctx, "ws1"); return err }, http.MethodGet, "/v1/workspaces/ws1", nil},
		{"DeleteWorkspace", func() error { return c.DeleteWorkspace(ctx, "ws1") }, http.MethodDelete, "/v1/workspaces/ws1", nil},
		{"CreateRuntime", func() error { _, err := c.CreateRuntime(ctx, "agent", []string{"--fast"}); return err }, http.MethodPost, "/v1/runtimes", map[string]any{"command": "agent", "args": []any{"--fast"}}},
		{"ListRuntimes", func() error { _, err := c.ListRuntimes(ctx); return err }, http.MethodGet, "/v1/runtimes", nil},
		{"GetRuntime", func() error { _, err := c.GetRuntime(ctx, "rt1"); return err }, http.MethodGet, "/v1/runtimes/rt1", nil},
		{"RestartRuntime", func() error { _, err := c.RestartRuntime(ctx, "rt1"); return err }, http.MethodPost, "/v1/runtimes/rt1/restart", nil},
		{"DeleteRuntime", func() error { return c.DeleteRuntime(ctx, "rt1") }, http.MethodDelete, "/v1/runtimes/rt1", nil},
		{"CreateSession", func() error { _, err := c.CreateSession(ctx, "rt1", "ws1"); return err }, http.MethodPost, "/v1/sessions", map[string]any{"runtimeId": "rt1", "workspaceId": "ws1"}},
		{"ListSessions", func() error { _, err := c.ListSessions(ctx, client.SessionFilter{}); return err }, http.MethodGet, "/v1/sessions", nil},
		{"GetSession", func() error { _, err := c.GetSession(ctx, "s1"); return err }, http.MethodGet, "/v1/sessions/s1", nil},
		{"Prompt", func() error { _, err := c.Prompt(ctx, "s1", "hello"); return err }, http.MethodPost, "/v1/sessions/s1/prompts", map[string]any{"text": "hello"}},
		{"Cancel", func() error { return c.Cancel(ctx, "s1") }, http.MethodPost, "/v1/sessions/s1/cancel", nil},
		{"CloseSession", func() error { return c.CloseSession(ctx, "s1") }, http.MethodPost, "/v1/sessions/s1/close", nil},
		{"DeleteSession", func() error { return c.DeleteSession(ctx, "s1") }, http.MethodDelete, "/v1/sessions/s1", nil},
	}

	for _, tc := range cases {
		if err := tc.call(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got := rs.last(t)
		if got.Method != tc.method || got.Path != tc.path {
			t.Fatalf("%s: %s %s, want %s %s", tc.name, got.Method, got.Path, tc.method, tc.path)
		}
		if tc.wantBody == nil {
			continue
		}
		if ct := got.Header.Get("Content-Type"); ct != "application/json" {
			t.Fatalf("%s: Content-Type = %q, want application/json", tc.name, ct)
		}
		var gotBody map[string]any
		if err := json.Unmarshal(got.Body, &gotBody); err != nil {
			t.Fatalf("%s: decode body %q: %v", tc.name, got.Body, err)
		}
		if !reflect.DeepEqual(gotBody, tc.wantBody) {
			t.Fatalf("%s: body = %#v, want %#v", tc.name, gotBody, tc.wantBody)
		}
	}
}

func TestIdempotencyKeys(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, nil)
	ctx := context.Background()

	t.Run("default keys are non-empty and fresh per call", func(t *testing.T) {
		c := rs.client(t)
		calls := []struct {
			name string
			call func() error
		}{
			{"Prompt", func() error { _, err := c.Prompt(ctx, "s1", "hi"); return err }},
			{"Cancel", func() error { return c.Cancel(ctx, "s1") }},
			{"CloseSession", func() error { return c.CloseSession(ctx, "s1") }},
			{"DeleteSession", func() error { return c.DeleteSession(ctx, "s1") }},
		}
		seen := make(map[string]bool)
		for _, tc := range calls {
			if err := tc.call(); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			key := rs.last(t).Header.Get("Idempotency-Key")
			if key == "" {
				t.Fatalf("%s: missing Idempotency-Key header", tc.name)
			}
			if seen[key] {
				t.Fatalf("%s: reused idempotency key %q", tc.name, key)
			}
			seen[key] = true
		}
	})

	t.Run("WithIdempotencyKeyFunc overrides the key", func(t *testing.T) {
		c := rs.client(t, client.WithIdempotencyKeyFunc(func() string { return "fixed-key" }))
		if _, err := c.Prompt(ctx, "s1", "hi"); err != nil {
			t.Fatalf("prompt: %v", err)
		}
		if got := rs.last(t).Header.Get("Idempotency-Key"); got != "fixed-key" {
			t.Fatalf("Idempotency-Key = %q, want fixed-key", got)
		}
		if err := c.DeleteSession(ctx, "s1"); err != nil {
			t.Fatalf("delete session: %v", err)
		}
		if got := rs.last(t).Header.Get("Idempotency-Key"); got != "fixed-key" {
			t.Fatalf("Idempotency-Key = %q, want fixed-key", got)
		}
	})

	t.Run("other methods send no key", func(t *testing.T) {
		c := rs.client(t)
		if _, err := c.CreateSession(ctx, "rt1", "ws1"); err != nil {
			t.Fatalf("create session: %v", err)
		}
		if got := rs.last(t).Header.Get("Idempotency-Key"); got != "" {
			t.Fatalf("CreateSession Idempotency-Key = %q, want empty", got)
		}
	})
}

func TestListSessionsFilterQuery(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, nil)
	c := rs.client(t)
	ctx := context.Background()

	cases := []struct {
		name   string
		filter client.SessionFilter
		want   url.Values
	}{
		{"empty filter sends no params", client.SessionFilter{}, url.Values{}},
		{"workspace only", client.SessionFilter{WorkspaceID: "ws1"}, url.Values{"workspaceId": {"ws1"}}},
		{"runtime only", client.SessionFilter{RuntimeID: "rt1"}, url.Values{"runtimeId": {"rt1"}}},
		{"both", client.SessionFilter{WorkspaceID: "ws1", RuntimeID: "rt1"}, url.Values{"workspaceId": {"ws1"}, "runtimeId": {"rt1"}}},
	}
	for _, tc := range cases {
		if _, err := c.ListSessions(ctx, tc.filter); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got := rs.last(t).Query
		if len(got) != len(tc.want) {
			t.Fatalf("%s: query = %v, want %v", tc.name, got, tc.want)
		}
		for key, values := range tc.want {
			if got.Get(key) != values[0] {
				t.Fatalf("%s: query[%s] = %q, want %q", tc.name, key, got.Get(key), values[0])
			}
		}
	}
}

func TestResponseEnvelopeDecoding(t *testing.T) {
	t.Parallel()

	const sessionBody = `{
		"id": "s1",
		"workspaceId": "ws1",
		"runtimeId": "rt1",
		"status": "idle",
		"revision": 3,
		"projection": {
			"revision": 3,
			"status": "idle",
			"turn": "t1",
			"messages": [{"id": "m1", "role": "user", "content": "hello"}],
			"tools": {"tool1": {"id": "tool1", "title": "shell", "status": "completed"}},
			"deleted": false
		},
		"createdAt": "2026-01-02T03:04:05Z",
		"updatedAt": "2026-01-02T03:04:06Z"
	}`
	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(sessionBody))
		case strings.HasSuffix(r.URL.Path, "/prompts"):
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"commandId":"cmd1","existing":true}`))
		default:
			defaultRespond(w, r)
		}
	})
	c := rs.client(t)
	ctx := context.Background()

	got, err := c.CreateSession(ctx, "rt1", "ws1")
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	if got.ID != "s1" || got.WorkspaceID != "ws1" || got.RuntimeID != "rt1" || got.Status != "idle" || got.Revision != 3 {
		t.Fatalf("session = %#v", got)
	}
	if got.Projection.Revision != 3 || got.Projection.Status != "idle" || got.Projection.Turn != "t1" || got.Projection.Deleted {
		t.Fatalf("projection = %#v", got.Projection)
	}
	if len(got.Projection.Messages) != 1 || got.Projection.Messages[0] != (client.Message{ID: "m1", Role: "user", Content: "hello"}) {
		t.Fatalf("messages = %#v", got.Projection.Messages)
	}
	if got.Projection.Tools["tool1"] != (client.Tool{ID: "tool1", Title: "shell", Status: "completed"}) {
		t.Fatalf("tools = %#v", got.Projection.Tools)
	}
	createdAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	if !got.CreatedAt.Equal(createdAt) || !got.UpdatedAt.Equal(createdAt.Add(time.Second)) {
		t.Fatalf("createdAt/updatedAt = %v / %v", got.CreatedAt, got.UpdatedAt)
	}

	result, err := c.Prompt(ctx, "s1", "hello")
	if err != nil {
		t.Fatalf("prompt: %v", err)
	}
	if result.CommandID != "cmd1" || !result.Existing {
		t.Fatalf("prompt result = %#v", result)
	}
}

func TestEventsStream(t *testing.T) {
	t.Parallel()

	snapshotData, err := json.Marshal(client.Session{
		ID: "s1", WorkspaceID: "ws1", RuntimeID: "rt1", Status: "idle", Revision: 1,
	})
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	updateData, err := json.Marshal(client.Event{
		Revision: 2,
		Type:     "message",
		Payload:  json.RawMessage(`{"id":"m1"}`),
	})
	if err != nil {
		t.Fatalf("marshal update: %v", err)
	}

	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("response writer does not support flushing")
			return
		}
		fmt.Fprintf(w, "id: 1\nevent: snapshot\ndata: %s\n\n", snapshotData)
		flusher.Flush()
		fmt.Fprintf(w, "id: 2\nevent: session.update\ndata: %s\n\n", updateData)
		flusher.Flush()
	})
	c := rs.client(t)
	ctx := context.Background()

	stream, err := c.Events(ctx, "s1", 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	defer stream.Close()

	first, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("next snapshot: %v", err)
	}
	if first.Name != "snapshot" || first.Revision != 1 {
		t.Fatalf("first event = %#v", first)
	}
	if first.Snapshot == nil || first.Update != nil {
		t.Fatalf("first event payloads: snapshot=%#v update=%#v", first.Snapshot, first.Update)
	}
	if first.Snapshot.ID != "s1" || first.Snapshot.Revision != 1 || first.Snapshot.WorkspaceID != "ws1" {
		t.Fatalf("snapshot = %#v", first.Snapshot)
	}

	second, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("next update: %v", err)
	}
	if second.Name != "session.update" || second.Revision != 2 {
		t.Fatalf("second event = %#v", second)
	}
	if second.Update == nil || second.Snapshot != nil {
		t.Fatalf("second event payloads: snapshot=%#v update=%#v", second.Snapshot, second.Update)
	}
	if second.Update.Revision != 2 || second.Update.Type != "message" {
		t.Fatalf("update = %#v", second.Update)
	}
	var payload map[string]string
	if err := json.Unmarshal(second.Update.Payload, &payload); err != nil {
		t.Fatalf("decode update payload: %v", err)
	}
	if payload["id"] != "m1" {
		t.Fatalf("update payload = %#v", payload)
	}

	if _, err := stream.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("next after stream end = %v, want io.EOF", err)
	}
}

func TestEventsResumeCursor(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
	})
	c := rs.client(t)
	ctx := context.Background()

	stream, err := c.Events(ctx, "s1", 7)
	if err != nil {
		t.Fatalf("events after=7: %v", err)
	}
	got := rs.last(t)
	if got.Path != "/v1/sessions/s1/events" {
		t.Fatalf("path = %q, want /v1/sessions/s1/events", got.Path)
	}
	if got.Query.Get("after") != "7" {
		t.Fatalf("after = %q, want 7", got.Query.Get("after"))
	}
	if _, err := stream.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("next on empty stream = %v, want io.EOF", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close stream: %v", err)
	}

	stream, err = c.Events(ctx, "s1", 0)
	if err != nil {
		t.Fatalf("events after=0: %v", err)
	}
	defer stream.Close()
	if got := rs.last(t); len(got.Query) != 0 {
		t.Fatalf("after=0 sent query %v, want none", got.Query)
	}
}

func TestEventsNon2xxError(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"session s1 not found"}}`))
	})
	c := rs.client(t)

	_, err := c.Events(context.Background(), "s1", 0)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v (%T), want *client.APIError", err, err)
	}
	if apiErr.Status != http.StatusNotFound || apiErr.Code != "not_found" || apiErr.Message != "session s1 not found" {
		t.Fatalf("apiErr = %#v", apiErr)
	}
}
