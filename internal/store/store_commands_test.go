package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"acp2api/internal/domain"
)

func TestStoreCommandIdempotencyAndBusyPrompt(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	database, value := seededStore(t)
	first := command(t, "cmd_"+strings.Repeat("e", 32), value.session.ID(), "key-1", "hash-1")
	result, err := database.BeginCommand(ctx, first)
	if err != nil || result.Existing {
		t.Fatalf("begin first = %#v, %v", result, err)
	}
	retry := command(t, "cmd_"+strings.Repeat("f", 32), value.session.ID(), "key-1", "hash-1")
	result, err = database.BeginCommand(ctx, retry)
	if err != nil || !result.Existing || result.Command.ID() != first.ID() {
		t.Fatalf("retry = %#v, %v", result, err)
	}
	mismatch := command(t, "cmd_"+strings.Repeat("1", 32), value.session.ID(), "key-1", "hash-2")
	if _, err := database.BeginCommand(ctx, mismatch); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("mismatch error = %v, want ErrConflict", err)
	}
	second := command(t, "cmd_"+strings.Repeat("2", 32), value.session.ID(), "key-2", "hash-2")
	if _, err := database.BeginCommand(ctx, second); !errors.Is(err, domain.ErrBusy) {
		t.Fatalf("second prompt error = %v, want ErrBusy", err)
	}
}
