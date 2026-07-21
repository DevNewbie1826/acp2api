package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func TestStoreStatusUpdateDoesNotOverwriteEventRevision(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	payload := raw(t, map[string]string{"id": "m1", "role": "user", "content": "hello"})
	if _, _, err := database.AppendEvent(context.Background(), value.session.ID(), session.EventMessage, payload); err != nil {
		t.Fatalf("append event: %v", err)
	}
	active, err := value.session.WithStatus(domain.SessionStatusActive, value.now)
	if err != nil {
		t.Fatalf("build active session: %v", err)
	}
	if err := database.UpdateSession(context.Background(), active); err != nil {
		t.Fatalf("update session: %v", err)
	}
	stored, err := database.GetSession(context.Background(), value.session.ID())
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	if stored.Revision() != 1 || stored.Status() != domain.SessionStatusActive {
		t.Fatalf("session = %#v", stored)
	}
}

func TestSetIdleIfActiveOnlyTransitionsActive(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	// A non-active session must not be flipped to idle.
	if err := database.SetIdleIfActive(ctx, seed.session.ID(), seed.now); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("idle from creating = %v, want conflict", err)
	}

	active, err := seed.session.WithStatus(domain.SessionStatusActive, seed.now)
	if err != nil {
		t.Fatalf("build active: %v", err)
	}
	if err := database.UpdateSession(ctx, active); err != nil {
		t.Fatalf("activate: %v", err)
	}
	if err := database.SetIdleIfActive(ctx, seed.session.ID(), seed.now); err != nil {
		t.Fatalf("idle from active: %v", err)
	}
	stored, err := database.GetSession(ctx, seed.session.ID())
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	if stored.Status() != domain.SessionStatusIdle {
		t.Fatalf("status = %s, want idle", stored.Status())
	}

	// A second transition loses the race and must report conflict.
	if err := database.SetIdleIfActive(ctx, seed.session.ID(), seed.now); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second idle = %v, want conflict", err)
	}
}

// TestSetIdleIfActiveDoesNotReopenClosedSession reproduces the completion/close
// race: the prompt completion's active-to-idle write must not overwrite a
// concurrent close, so a later Prompt is still rejected by the closed state.
func TestSetIdleIfActiveDoesNotReopenClosedSession(t *testing.T) {
	t.Parallel()

	database, seed := seededStore(t)
	ctx := context.Background()

	active, err := seed.session.WithStatus(domain.SessionStatusActive, seed.now)
	if err != nil {
		t.Fatalf("build active: %v", err)
	}
	if err := database.UpdateSession(ctx, active); err != nil {
		t.Fatalf("activate: %v", err)
	}

	// Completion reads the active session, then CloseSession commits closed.
	closed, err := active.WithStatus(domain.SessionStatusClosed, seed.now)
	if err != nil {
		t.Fatalf("build closed: %v", err)
	}
	if err := database.UpdateSession(ctx, closed); err != nil {
		t.Fatalf("close: %v", err)
	}

	// The stale completion write now loses the race instead of clobbering closed.
	if err := database.SetIdleIfActive(ctx, seed.session.ID(), seed.now); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("stale idle write = %v, want conflict", err)
	}
	stored, err := database.GetSession(ctx, seed.session.ID())
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	if stored.Status() != domain.SessionStatusClosed {
		t.Fatalf("status = %s, want closed", stored.Status())
	}
}

func TestCreateSessionRejectsDeletedParent(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	ctx := context.Background()

	workspace, err := domain.NewWorkspace(idWorkspace(t, "f"), "/work/orphan", now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	runtime, err := domain.NewRuntime(idRuntime(t), "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	if err := database.CreateWorkspace(ctx, workspace); err != nil {
		t.Fatalf("create workspace: %v", err)
	}
	if err := database.CreateRuntime(ctx, runtime); err != nil {
		t.Fatalf("create runtime: %v", err)
	}
	if err := database.DeleteWorkspace(ctx, workspace.ID()); err != nil {
		t.Fatalf("delete workspace: %v", err)
	}

	acpID, err := domain.ParseACPSessionID("fake-orphan")
	if err != nil {
		t.Fatalf("ACP ID: %v", err)
	}
	value, err := domain.NewSession(idSession(t), workspace.ID(), runtime.ID(), acpID, domain.SessionStatusCreating, 0, now, now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	if err := database.CreateSession(ctx, value, session.EmptyProjection()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("create session over deleted workspace = %v, want not found", err)
	}
	if _, err := database.GetSession(ctx, value.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("orphan session readable = %v, want not found", err)
	}
}
