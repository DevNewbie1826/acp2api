package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func TestGetSessionSnapshotConsistent(t *testing.T) {
	t.Parallel()
	database, seed := seededStore(t)
	ctx := context.Background()

	// Append an event to advance the revision.
	_, _, err := database.AppendEvent(ctx, seed.session.ID(), session.EventMessage, raw(t, map[string]string{"id": "m1", "role": "agent", "content": "hi"}))
	if err != nil {
		t.Fatalf("append event: %v", err)
	}

	value, projection, err := database.GetSessionSnapshot(ctx, seed.session.ID())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if value.Revision() != projection.Revision {
		t.Fatalf("session revision %d != projection revision %d", value.Revision(), projection.Revision)
	}
	if value.Revision() != 1 {
		t.Fatalf("revision = %d, want 1", value.Revision())
	}
}

func TestGetSessionSnapshotNotFound(t *testing.T) {
	t.Parallel()
	database, _ := seededStore(t)
	ctx := context.Background()

	missing, err := domain.ParseSessionID("ses_" + strings.Repeat("f", 32))
	if err != nil {
		t.Fatalf("missing id: %v", err)
	}
	if _, _, err := database.GetSessionSnapshot(ctx, missing); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("snapshot missing = %v, want ErrNotFound", err)
	}
}

func TestHardDeleteSessionWithReceipt(t *testing.T) {
	t.Parallel()
	database, seed := seededStore(t)
	ctx := context.Background()

	event, err := database.HardDeleteSessionWithReceipt(ctx, seed.session.ID(), "key-1", 204, time.Hour)
	if err != nil {
		t.Fatalf("hard delete with receipt: %v", err)
	}
	if event.Revision != 1 {
		t.Fatalf("event revision = %d, want 1", event.Revision)
	}
	if event.Type != session.EventSessionDeleted {
		t.Fatalf("event type = %s", event.Type)
	}

	// Session must be gone.
	if _, err := database.GetSession(ctx, seed.session.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("session after delete = %v, want ErrNotFound", err)
	}

	// Receipt must exist and return 204.
	status, err := database.GetDeleteReceipt(ctx, seed.session.ID(), "key-1")
	if err != nil {
		t.Fatalf("get receipt: %v", err)
	}
	if status != 204 {
		t.Fatalf("receipt status = %d, want 204", status)
	}
}

func TestGetDeleteReceiptNotFound(t *testing.T) {
	t.Parallel()
	database, seed := seededStore(t)
	ctx := context.Background()

	if _, err := database.GetDeleteReceipt(ctx, seed.session.ID(), "missing-key"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("receipt = %v, want ErrNotFound", err)
	}
}

func TestGetDeleteReceiptExpired(t *testing.T) {
	t.Parallel()
	database, seed := seededStore(t)
	ctx := context.Background()

	// Insert a receipt that expired before the fixed clock's now.
	if _, err := database.HardDeleteSessionWithReceipt(ctx, seed.session.ID(), "key-exp", 204, -time.Second); err != nil {
		t.Fatalf("hard delete: %v", err)
	}
	if _, err := database.GetDeleteReceipt(ctx, seed.session.ID(), "key-exp"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expired receipt = %v, want ErrNotFound", err)
	}
}

func TestPruneDeleteReceipts(t *testing.T) {
	t.Parallel()
	database, seed := seededStore(t)
	ctx := context.Background()

	if _, err := database.HardDeleteSessionWithReceipt(ctx, seed.session.ID(), "key-prune", 204, -time.Second); err != nil {
		t.Fatalf("hard delete: %v", err)
	}
	deleted, err := database.PruneDeleteReceipts(ctx)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("pruned = %d, want 1", deleted)
	}
}
