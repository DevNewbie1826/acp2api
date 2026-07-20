package store_test

import (
	"context"
	"errors"
	"testing"

	"acp2api/internal/domain"
)

func TestStoreRejectsDuplicateWorkspacePath(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	database, value := seededStore(t)
	duplicate, err := domain.NewWorkspace(idWorkspace(t, "b"), value.workspace.RootPath(), value.now, value.now)
	if err != nil {
		t.Fatalf("duplicate value: %v", err)
	}
	if err := database.CreateWorkspace(ctx, duplicate); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate workspace error = %v, want ErrConflict", err)
	}
}
