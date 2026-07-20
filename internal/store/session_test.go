package store_test

import (
	"context"
	"testing"

	"acp2api/internal/domain"
	"acp2api/internal/session"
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
