package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func TestStorePersistsOrderedEventsAndTombstones(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	database, value := seededStore(t)
	payload, err := session.EncodePayload(map[string]string{"id": "m1", "role": "user", "content": "hello"})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	event, projection, err := database.AppendEvent(ctx, value.session.ID(), session.EventMessage, payload)
	if err != nil {
		t.Fatalf("append event: %v", err)
	}
	if event.Revision != 1 || projection.Revision != 1 || len(projection.Messages) != 1 {
		t.Fatalf("event/projection = %#v / %#v", event, projection)
	}

	events, truncated, err := database.EventsAfter(ctx, value.session.ID(), 0)
	if err != nil || truncated || len(events) != 1 || events[0].Revision != 1 {
		t.Fatalf("events = %#v, truncated = %t, err = %v", events, truncated, err)
	}
	if _, err := database.TombstoneSession(ctx, value.session.ID(), nil); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	if _, _, err := database.AppendEvent(ctx, value.session.ID(), session.EventTurn, raw(t, map[string]string{"status": "running"})); !errors.Is(err, domain.ErrDeleted) {
		t.Fatalf("late append error = %v, want ErrDeleted", err)
	}
	if _, err := database.GetSession(ctx, value.session.ID()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("deleted get error = %v, want ErrNotFound", err)
	}
}

func TestStoreSerializesConcurrentEventAppends(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	const appenders = 4
	var group sync.WaitGroup
	errors := make(chan error, appenders)
	for index := range appenders {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			payload, err := json.Marshal(map[string]string{
				"id":      fmt.Sprintf("m%d", index),
				"role":    "agent",
				"content": "chunk",
			})
			if err != nil {
				errors <- err
				return
			}
			_, _, err = database.AppendEvent(context.Background(), value.session.ID(), session.EventMessage, payload)
			errors <- err
		}(index)
	}
	group.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatalf("concurrent append: %v", err)
		}
	}
	events, truncated, err := database.EventsAfter(context.Background(), value.session.ID(), 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	if truncated {
		t.Fatal("unexpected replay truncation")
	}
	if len(events) != appenders {
		t.Fatalf("event count = %d, want %d", len(events), appenders)
	}
	for index, event := range events {
		if event.Revision != uint64(index+1) {
			t.Fatalf("event %d revision = %d", index, event.Revision)
		}
	}
}
