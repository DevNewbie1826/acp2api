package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

// replayResult carries the outcome of an EventsAfter call out of its goroutine.
type replayResult struct {
	events    []session.Event
	truncated bool
	err       error
}

// runDeleteDuringReplay pauses EventsAfter after the liveness preflight via the
// store's test hook, runs delete while the replay is suspended in the
// ensureLiveSession-to-revision-query gap, then resumes it and asserts the
// hard-delete fallback: no error, no events, truncated=false. The SSE consumer
func runDeleteDuringReplay(t *testing.T, database *store.Store, sessionID domain.SessionID, delete func() error) {
	t.Helper()
	ctx := context.Background()

	replayPaused := make(chan struct{})
	resumeReplay := make(chan struct{})
	database.SetTestReplayHook(func() {
		close(replayPaused)
		<-resumeReplay
	})

	resultCh := make(chan replayResult, 1)
	go func() {
		events, truncated, err := database.EventsAfter(ctx, sessionID, 0)
		resultCh <- replayResult{events: events, truncated: truncated, err: err}
	}()

	select {
	case <-replayPaused:
	case <-time.After(5 * time.Second):
		t.Fatal("EventsAfter did not reach the replay window")
	}

	// Delete the session and its events while the replay is parked between
	// the preflight and the revision lookup.
	if err := delete(); err != nil {
		t.Fatalf("delete during replay: %v", err)
	}

	close(resumeReplay)

	select {
	case result := <-resultCh:
		if result.err != nil {
			t.Fatalf("EventsAfter during hard-delete race = %v, want nil", result.err)
		}
		if len(result.events) != 0 {
			t.Fatalf("EventsAfter returned %d events, want 0", len(result.events))
		}
		if result.truncated {
			t.Fatal("EventsAfter truncated = true, want false")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("EventsAfter did not return after replay resumed")
	}
}

// TestEventsAfterHardDeleteRace verifies that when a session is hard-deleted
// between the preflight liveness check and the revision lookup inside
// EventsAfter, the call returns the events read so far (empty) with
// truncated=false instead of an error. This allows the SSE consumer to still
// receive the buffered terminal event from its subscription channel.
//
// Before the fix, the revision lookup returned sql.ErrNoRows which was wrapped
// as a fatal error, causing sessionEvents to exit before consuming the queued
// session.deleted event.
func TestEventsAfterHardDeleteRace(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	// Append an event so there's something to replay.
	if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventMessage, raw(t, map[string]string{"id": "m1", "role": "user", "content": "hi"})); err != nil {
		t.Fatalf("append event: %v", err)
	}

	runDeleteDuringReplay(t, database, seed.session.ID(), func() error {
		_, err := database.HardDeleteSession(ctx, seed.session.ID())
		return err
	})
}

// TestEventsAfterReturnsEmptyAfterHardDelete verifies the deterministic path:
// once a session is hard-deleted, EventsAfter returns ErrNotFound from the
// preflight (the session row no longer exists).
func TestEventsAfterReturnsNotFoundAfterHardDelete(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	if _, err := database.HardDeleteSession(ctx, seed.session.ID()); err != nil {
		t.Fatalf("hard delete: %v", err)
	}

	_, _, err := database.EventsAfter(ctx, seed.session.ID(), 0)
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("EventsAfter after hard delete = %v, want ErrNotFound", err)
	}
}

// TestEventsAfterSurvivesReceiptDeleteRace specifically exercises the
// HardDeleteSessionWithReceipt path (used by the DELETE endpoint) racing
// against EventsAfter, which is the exact production scenario from the finding.
func TestEventsAfterSurvivesReceiptDeleteRace(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	if _, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventMessage, raw(t, map[string]string{"id": "m1", "role": "user", "content": "hi"})); err != nil {
		t.Fatalf("append event: %v", err)
	}

	runDeleteDuringReplay(t, database, seed.session.ID(), func() error {
		_, err := database.HardDeleteSessionWithReceipt(ctx, seed.session.ID(), "race-key", 204, time.Hour)
		return err
	})
}
