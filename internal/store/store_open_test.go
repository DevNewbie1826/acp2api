package store_test

import (
	"context"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/store"
)

func TestStoreRejectsSQLiteURIPath(t *testing.T) {
	t.Parallel()

	_, err := store.Open(
		context.Background(),
		"file:///tmp/acp2api.sqlite",
		clock.FixedClock{Time: time.Date(2026, time.January, 2, 0, 0, 0, 0, time.UTC)},
	)
	if err == nil {
		t.Fatal("expected SQLite URI path rejection")
	}
}
