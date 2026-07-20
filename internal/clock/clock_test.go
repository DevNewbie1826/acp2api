package clock_test

import (
	"testing"
	"time"

	"acp2api/internal/clock"
)

var (
	_ clock.Clock = clock.RealClock{}
	_ clock.Clock = clock.FixedClock{}
)

func TestFixedClockNow(t *testing.T) {
	t.Parallel()

	want := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	got := (clock.FixedClock{Time: want}).Now()
	if got != want {
		t.Errorf("time = %v, want %v", got, want)
	}
}
