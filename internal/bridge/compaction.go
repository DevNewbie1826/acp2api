package bridge

import (
	"context"
	"time"
)

// CompactionConfig holds tuning parameters for background database compaction.
type CompactionConfig struct {
	Interval      time.Duration // how often to run (default 10m)
	EventRetain   int           // events to keep per live session (default 200)
	CommandMaxAge time.Duration // max age for terminal commands (default 24h)
	DeletedMaxAge time.Duration // max age for soft-deleted entities (default 168h = 7d)
}

// DefaultCompactionConfig returns sensible defaults for production use.
func DefaultCompactionConfig() CompactionConfig {
	return CompactionConfig{
		Interval:      10 * time.Minute,
		EventRetain:   200,
		CommandMaxAge: 24 * time.Hour,
		DeletedMaxAge: 168 * time.Hour,
	}
}

// StartCompaction launches a background goroutine that periodically compacts the DB.
// Stops when ctx is cancelled. Must be called after Restore().
func (m *Manager) StartCompaction(ctx context.Context, config CompactionConfig) {
	go func() {
		m.runCompaction(ctx, config)

		ticker := time.NewTicker(config.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.runCompaction(ctx, config)
			}
		}
	}()
}

func (m *Manager) runCompaction(ctx context.Context, config CompactionConfig) {
	var totalDeleted int64

	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	events, err := m.store.CompactEvents(opCtx, config.EventRetain)
	cancel()
	if err != nil {
		m.logger.Error("compact events", "error", err)
	} else {
		totalDeleted += events
	}

	opCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	commands, err := m.store.PruneCommands(opCtx, config.CommandMaxAge)
	cancel()
	if err != nil {
		m.logger.Error("prune commands", "error", err)
	} else {
		totalDeleted += commands
	}

	opCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	purge, err := m.store.PurgeDeleted(opCtx, config.DeletedMaxAge)
	cancel()
	if err != nil {
		m.logger.Error("purge deleted", "error", err)
	} else {
		totalDeleted += purge.Sessions + purge.Runtimes + purge.Workspaces
	}

	if totalDeleted > 1000 {
		opCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
		if err := m.store.Vacuum(opCtx); err != nil {
			m.logger.Error("vacuum", "error", err)
		}
		cancel()
	}

	if totalDeleted > 0 {
		m.logger.Info("compaction complete",
			"events", events,
			"commands", commands,
			"purged_sessions", purge.Sessions,
			"purged_runtimes", purge.Runtimes,
			"purged_workspaces", purge.Workspaces,
			"total_deleted", totalDeleted,
		)
	}
}
