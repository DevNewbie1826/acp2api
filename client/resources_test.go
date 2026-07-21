package client_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"acp2api/client"
)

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
		before := rs.count()
		if err := tc.call(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		after := rs.count()
		if after-before != 1 {
			t.Fatalf("%s: expected exactly 1 request, got %d", tc.name, after-before)
		}
		got := rs.at(t, before)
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

// TestCapabilitiesDecoding verifies all five capability flags survive JSON
// round-trip through the client Runtime type.
func TestCapabilitiesDecoding(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id": "rt1",
			"command": "agent",
			"args": [],
			"status": "running",
			"generation": 1,
			"capabilities": {
				"loadSession": true,
				"list": true,
				"resume": false,
				"close": true,
				"delete": true
			},
			"createdAt": "2026-01-01T00:00:00Z",
			"updatedAt": "2026-01-01T00:00:00Z"
		}`))
	})
	c := rs.client(t)

	rt, err := c.GetRuntime(context.Background(), "rt1")
	if err != nil {
		t.Fatalf("get runtime: %v", err)
	}
	caps := rt.Capabilities
	if !caps.LoadSession || !caps.List || caps.Resume || !caps.Close || !caps.Delete {
		t.Fatalf("capabilities = %+v, want {LoadSession:true List:true Resume:false Close:true Delete:true}", caps)
	}
}
