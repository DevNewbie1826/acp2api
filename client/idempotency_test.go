package client_test

import (
	"context"
	"testing"

	"acp2api/client"
)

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

// TestIdempotencyKeyPrecedence verifies that a per-call idempotency key wins
// over a globally configured Idempotency-Key header.
func TestIdempotencyKeyPrecedence(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, nil)
	c := rs.client(t, client.WithHeader("Idempotency-Key", "global"))

	if _, err := c.PromptWithKey(context.Background(), "s1", "hello", "retry-key"); err != nil {
		t.Fatalf("prompt: %v", err)
	}
	got := rs.last(t).Header.Get("Idempotency-Key")
	if got != "retry-key" {
		t.Fatalf("Idempotency-Key = %q, want %q", got, "retry-key")
	}
}

// TestPromptEmptySessionDoesNotConsumeKey verifies that Prompt validates the
// session ID before invoking the idempotency-key generator, so an invalid call
// never consumes a (possibly stateful or externally allocated) key.
func TestPromptEmptySessionDoesNotConsumeKey(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, nil)
	var calls int
	c := rs.client(t, client.WithIdempotencyKeyFunc(func() string {
		calls++
		return "key"
	}))

	if _, err := c.Prompt(context.Background(), "", "hi"); err == nil {
		t.Fatal("Prompt with empty sessionID = nil error, want requireID error")
	}
	if calls != 0 {
		t.Fatalf("idempotency key generator called %d times, want 0", calls)
	}
}
