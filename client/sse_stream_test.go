package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"

	"acp2api/client"
)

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
		_, _ = fmt.Fprintf(w, "id: 1\nevent: snapshot\ndata: %s\n\n", snapshotData)
		flusher.Flush()
		_, _ = fmt.Fprintf(w, "id: 2\nevent: session.update\ndata: %s\n\n", updateData)
		flusher.Flush()
	})
	c := rs.client(t)
	ctx := context.Background()

	stream, err := c.Events(ctx, "s1", 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	defer func() { _ = stream.Close() }()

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
	defer func() { _ = stream.Close() }()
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
