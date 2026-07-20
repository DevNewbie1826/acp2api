package store_test

import (
	"context"
	"strings"
	"testing"

	"acp2api/internal/domain"
)

func TestStoreMarksUnfinishedCommandsRecoveryRequired(t *testing.T) {
	t.Parallel()

	database, value := seededStore(t)
	first := command(t, "cmd_"+strings.Repeat("e", 32), value.session.ID(), "key-1", "hash-1")
	if _, err := database.BeginCommand(context.Background(), first); err != nil {
		t.Fatalf("begin command: %v", err)
	}
	changed, err := database.MarkUnfinishedCommandsRecoveryRequired(context.Background())
	if err != nil || changed != 1 {
		t.Fatalf("mark unfinished = %d, %v", changed, err)
	}
	stored, err := database.GetCommand(context.Background(), first.ID())
	if err != nil {
		t.Fatalf("get command: %v", err)
	}
	if stored.Command.Status() != domain.CommandStatusRecoveryRequired || stored.ResponseStatus != 409 {
		t.Fatalf("command = %#v", stored)
	}
	second := command(t, "cmd_"+strings.Repeat("f", 32), value.session.ID(), "key-2", "hash-2")
	if _, err := database.BeginCommand(context.Background(), second); err != nil {
		t.Fatalf("new command after recovery status: %v", err)
	}
}
