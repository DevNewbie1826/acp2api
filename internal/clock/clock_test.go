package clock_test

import (
	"testing"
	"time"

	"acp2api/internal/clock"
)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time {
	return c.now
}

var _ clock.Clock = clock.RealClock{}

func TestClockCanBeInjected(t *testing.T) {
	t.Parallel()

	want := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	got := observedAt(fixedClock{now: want})
	if !got.Equal(want) {
		t.Errorf("time = %v, want %v", got, want)
	}
}

func observedAt(source clock.Clock) time.Time {
	return source.Now()
}
