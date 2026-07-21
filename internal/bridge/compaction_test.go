package bridge

import (
	"testing"
	"time"
)

func TestCompactionConfigValidateRejectsZero(t *testing.T) {
	t.Parallel()
	if err := (CompactionConfig{}).Validate(); err == nil {
		t.Fatal("zero config must be rejected")
	}
}

func TestCompactionConfigValidateRejectsNegative(t *testing.T) {
	t.Parallel()
	cases := []CompactionConfig{
		{Interval: -time.Second, EventRetain: 1, CommandMaxAge: time.Hour, DeletedMaxAge: time.Hour},
		{Interval: time.Minute, EventRetain: 0, CommandMaxAge: time.Hour, DeletedMaxAge: time.Hour},
		{Interval: time.Minute, EventRetain: 1, CommandMaxAge: -time.Hour, DeletedMaxAge: time.Hour},
		{Interval: time.Minute, EventRetain: 1, CommandMaxAge: time.Hour, DeletedMaxAge: 0},
	}
	for _, config := range cases {
		if err := config.Validate(); err == nil {
			t.Fatalf("config %+v must be rejected", config)
		}
	}
}

func TestCompactionConfigValidateAcceptsDefaults(t *testing.T) {
	t.Parallel()
	if err := DefaultCompactionConfig().Validate(); err != nil {
		t.Fatalf("default config must be valid: %v", err)
	}
}

func TestStartCompactionRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	manager := &Manager{}
	if err := manager.StartCompaction(t.Context(), CompactionConfig{}); err == nil {
		t.Fatal("StartCompaction must reject zero config without spawning a goroutine")
	}
}
