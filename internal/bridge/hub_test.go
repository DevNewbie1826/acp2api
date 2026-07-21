package bridge

import (
	"testing"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func mustSessionID(t *testing.T) domain.SessionID {
	t.Helper()
	id, err := domain.NewSessionID()
	if err != nil {
		t.Fatalf("session ID: %v", err)
	}
	return id
}

func TestPublishTerminalClosesSubscribers(t *testing.T) {
	t.Parallel()
	hub := NewHub()
	id := mustSessionID(t)

	channel, unsubscribe, err := hub.Subscribe(id)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsubscribe()

	event := session.Event{Revision: 1, Type: session.EventSessionDeleted}
	hub.PublishTerminal(id, event)

	received, open := <-channel
	if !open {
		t.Fatal("channel closed before delivering terminal event")
	}
	if received.Type != session.EventSessionDeleted {
		t.Fatalf("event type = %s", received.Type)
	}
	if _, open := <-channel; open {
		t.Fatal("channel must be closed after terminal event")
	}
}

func TestPublishTerminalReleasesCapacity(t *testing.T) {
	t.Parallel()
	hub := NewHub()
	id := mustSessionID(t)

	channel, _, err := hub.Subscribe(id)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	hub.PublishTerminal(id, session.Event{Revision: 1, Type: session.EventSessionDeleted})
	// Drain the delivered event so the channel is fully consumed.
	<-channel

	// The released slot must be reusable.
	if _, unsubscribe, err := hub.Subscribe(id); err != nil {
		t.Fatalf("re-subscribe after terminal: %v", err)
	} else {
		unsubscribe()
	}
}

func TestPublishTerminalDoesNotPanicOnEmptyChannel(t *testing.T) {
	t.Parallel()
	hub := NewHub()
	id := mustSessionID(t)

	// Fill the channel buffer so the terminal send hits the default branch.
	channel, unsubscribe, err := hub.Subscribe(id)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsubscribe()
	for range 64 {
		hub.Publish(id, session.Event{Revision: 1, Type: session.EventMessage})
	}
	// Must not panic even though the buffer is full.
	hub.PublishTerminal(id, session.Event{Revision: 2, Type: session.EventSessionDeleted})
	if _, open := <-channel; open {
		// Drain remaining buffered events; channel must eventually close.
		for range channel {
		}
	}
}

// TestPublishTerminalReleasesGlobalAndPerSessionCapacity fills both the global
// and per-session subscriber limits, then proves PublishTerminal releases all
// capacity so new subscriptions succeed.
func TestPublishTerminalReleasesGlobalAndPerSessionCapacity(t *testing.T) {
	t.Parallel()
	hub := NewHub()

	// Fill the per-session limit (16) on one session.
	id := mustSessionID(t)
	var channels []<-chan session.Event
	for range maxSubscribersPerSession {
		ch, _, err := hub.Subscribe(id)
		if err != nil {
			t.Fatalf("subscribe %d: %v", len(channels), err)
		}
		channels = append(channels, ch)
	}
	// The 17th must fail.
	if _, _, err := hub.Subscribe(id); err == nil {
		t.Fatal("per-session limit not enforced")
	}

	// PublishTerminal releases all 16 slots.
	hub.PublishTerminal(id, session.Event{Revision: 1, Type: session.EventSessionDeleted})
	for _, ch := range channels {
		for range ch {
		}
	}

	// All 16 slots are reusable.
	for range maxSubscribersPerSession {
		if _, unsub, err := hub.Subscribe(id); err != nil {
			t.Fatalf("re-subscribe after terminal: %v", err)
		} else {
			unsub()
		}
	}

	// Fill the global limit (128) across distinct sessions.
	var globalChannels []<-chan session.Event
	var globalUnsubs []func()
	for range maxSubscribersTotal {
		sid := mustSessionID(t)
		ch, unsub, err := hub.Subscribe(sid)
		if err != nil {
			t.Fatalf("global subscribe %d: %v", len(globalChannels), err)
		}
		globalChannels = append(globalChannels, ch)
		globalUnsubs = append(globalUnsubs, unsub)
	}
	// The 129th must fail.
	if _, _, err := hub.Subscribe(mustSessionID(t)); err == nil {
		t.Fatal("global limit not enforced")
	}
	// Release all via unsubscribe.
	for _, unsub := range globalUnsubs {
		unsub()
	}
	// Global capacity is fully reusable.
	if _, unsub, err := hub.Subscribe(mustSessionID(t)); err != nil {
		t.Fatalf("re-subscribe after global release: %v", err)
	} else {
		unsub()
	}
}
