package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func TestStoreCanonicalizesToolUpdateEvents(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	for _, payload := range []map[string]string{
		{"id": "tool-1", "title": "shell", "status": "pending"},
		{"id": "tool-1", "status": "completed"},
	} {
		if _, _, err := database.AppendEvent(context.Background(), value.session.ID(), session.EventTool, raw(t, payload)); err != nil {
			t.Fatalf("append tool event: %v", err)
		}
	}
	events, truncated, err := database.EventsAfter(context.Background(), value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	var payload map[string]string
	if err := json.Unmarshal(events[1].Payload, &payload); err != nil {
		t.Fatalf("decode canonical event: %v", err)
	}
	if payload["title"] != "shell" || payload["status"] != "completed" {
		t.Fatalf("canonical payload = %#v", payload)
	}
}

// TestStoreCanonicalizesToolPatchEvents verifies that a tool_call_update patch
// (EventToolPatch) is persisted and replayed as a complete EventTool carrying
// the merged tool state, so SSE replay/live consumers never observe a partial
// {id,title} or {id,status} frame that omits retained fields.
func TestStoreCanonicalizesToolPatchEvents(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	ctx := context.Background()
	create, err := json.Marshal(map[string]string{"id": "tool-1", "title": "shell", "status": "completed"})
	if err != nil {
		t.Fatalf("marshal create: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, value.session.ID(), session.EventTool, create); err != nil {
		t.Fatalf("append tool create: %v", err)
	}

	// Title-only patch after a completed tool must retain status:"completed".
	titlePatch, err := json.Marshal(map[string]any{"id": "tool-1", "title": "renamed"})
	if err != nil {
		t.Fatalf("marshal title patch: %v", err)
	}
	event, projection, err := database.AppendEvent(ctx, value.session.ID(), session.EventToolPatch, titlePatch)
	if err != nil {
		t.Fatalf("append title patch: %v", err)
	}
	if event.Type != session.EventTool {
		t.Fatalf("canonical event type = %s, want tool", event.Type)
	}
	var titlePayload map[string]string
	if err := json.Unmarshal(event.Payload, &titlePayload); err != nil {
		t.Fatalf("decode canonical title patch: %v", err)
	}
	if titlePayload["title"] != "renamed" || titlePayload["status"] != "completed" {
		t.Fatalf("title-only canonical payload = %#v, want complete merged tool", titlePayload)
	}
	if got := projection.Tools["tool-1"]; got.Title != "renamed" || got.Status != "completed" {
		t.Fatalf("projection tool = %#v, want merged title+status", got)
	}

	// Status-only patch after creation must retain the title.
	statusPatch, err := json.Marshal(map[string]any{"id": "tool-1", "status": "failed"})
	if err != nil {
		t.Fatalf("marshal status patch: %v", err)
	}
	event, _, err = database.AppendEvent(ctx, value.session.ID(), session.EventToolPatch, statusPatch)
	if err != nil {
		t.Fatalf("append status patch: %v", err)
	}
	if event.Type != session.EventTool {
		t.Fatalf("canonical event type = %s, want tool", event.Type)
	}
	var statusPayload map[string]string
	if err := json.Unmarshal(event.Payload, &statusPayload); err != nil {
		t.Fatalf("decode canonical status patch: %v", err)
	}
	if statusPayload["title"] != "renamed" || statusPayload["status"] != "failed" {
		t.Fatalf("status-only canonical payload = %#v, want complete merged tool", statusPayload)
	}

	// Replay must deliver the canonical complete events, not raw patches.
	events, truncated, err := database.EventsAfter(ctx, value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	if len(events) != 3 {
		t.Fatalf("event count = %d, want 3", len(events))
	}
	for index, replayed := range events[1:] {
		if replayed.Type != session.EventTool {
			t.Fatalf("replayed event %d type = %s, want tool", index+1, replayed.Type)
		}
	}
	var replayed map[string]string
	if err := json.Unmarshal(events[1].Payload, &replayed); err != nil {
		t.Fatalf("decode replayed title patch: %v", err)
	}
	if replayed["title"] != "renamed" || replayed["status"] != "completed" {
		t.Fatalf("replayed title patch = %#v, want complete merged tool", replayed)
	}
}

// TestStoreRejectsBlankStatusToolPatch verifies that a tool_call_update patch
// carrying an explicit empty-string status is rejected at append time, so no
// blank-status frame is persisted, replayed, or canonicalized into an EventTool
// that the reducer would itself reject on reload.
func TestStoreRejectsBlankStatusToolPatch(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	ctx := context.Background()
	create, err := json.Marshal(map[string]string{"id": "tool-1", "title": "shell", "status": "running"})
	if err != nil {
		t.Fatalf("marshal create: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, value.session.ID(), session.EventTool, create); err != nil {
		t.Fatalf("append tool create: %v", err)
	}

	blankPatch, err := json.Marshal(map[string]any{"id": "tool-1", "status": ""})
	if err != nil {
		t.Fatalf("marshal blank patch: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, value.session.ID(), session.EventToolPatch, blankPatch); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("append blank status patch = %v, want ErrConflict", err)
	}

	// The rejected patch must not advance the revision, persist, or replay.
	events, truncated, err := database.EventsAfter(ctx, value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	if len(events) != 1 {
		t.Fatalf("event count = %d, want 1 (blank patch not persisted)", len(events))
	}
	projection, err := database.Projection(ctx, value.session.ID())
	if err != nil {
		t.Fatalf("projection: %v", err)
	}
	if got := projection.Tools["tool-1"]; got.Status != "running" {
		t.Fatalf("tool status = %q, want running (unchanged by rejected patch)", got.Status)
	}
}

// TestStoreEmptyTitlePatchRoundTrips verifies that an explicit empty-title patch
// clears the title both in the stored projection and when the canonical event
// stream is replayed through Apply. Before the fix, the canonical EventTool
// carrying "title":"" was re-decoded with the old absent-title heuristic,
// restoring the stale title on replay.
func TestStoreEmptyTitlePatchRoundTrips(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	ctx := context.Background()
	create, err := json.Marshal(map[string]string{"id": "tool-1", "title": "shell", "status": "running"})
	if err != nil {
		t.Fatalf("marshal create: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, value.session.ID(), session.EventTool, create); err != nil {
		t.Fatalf("append tool create: %v", err)
	}

	clearPatch, err := json.Marshal(map[string]any{"id": "tool-1", "title": ""})
	if err != nil {
		t.Fatalf("marshal clear patch: %v", err)
	}
	event, projection, err := database.AppendEvent(ctx, value.session.ID(), session.EventToolPatch, clearPatch)
	if err != nil {
		t.Fatalf("append empty-title patch: %v", err)
	}
	if event.Type != session.EventTool {
		t.Fatalf("canonical event type = %s, want tool", event.Type)
	}
	if got := projection.Tools["tool-1"].Title; got != "" {
		t.Fatalf("stored projection title = %q, want empty", got)
	}

	// Replay the full canonical stream through Apply and confirm the cleared
	// title survives the round trip.
	events, truncated, err := database.EventsAfter(ctx, value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	replayed := session.EmptyProjection()
	for _, ev := range events {
		replayed, err = session.Apply(replayed, ev)
		if err != nil {
			t.Fatalf("apply event %d: %v", ev.Revision, err)
		}
	}
	if got := replayed.Tools["tool-1"].Title; got != "" {
		t.Fatalf("replayed projection title = %q, want empty", got)
	}
	if got := replayed.Tools["tool-1"].Status; got != "running" {
		t.Fatalf("replayed projection status = %q, want running", got)
	}
}
