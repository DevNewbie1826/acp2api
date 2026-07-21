package bridge

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrInvalidCompactionConfig reports that a CompactionConfig is unusable.
var ErrInvalidCompactionConfig = errors.New("invalid compaction config")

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

// Validate rejects zero or negative parameters that would panic the ticker
// or delete all retained data.
func (c CompactionConfig) Validate() error {
	if c.Interval <= 0 {
		return fmt.Errorf("%w: interval must be positive", ErrInvalidCompactionConfig)
	}
	if c.EventRetain < 1 {
		return fmt.Errorf("%w: event retain must be at least 1", ErrInvalidCompactionConfig)
	}
	if c.CommandMaxAge <= 0 {
		return fmt.Errorf("%w: command max age must be positive", ErrInvalidCompactionConfig)
	}
	if c.DeletedMaxAge <= 0 {
		return fmt.Errorf("%w: deleted max age must be positive", ErrInvalidCompactionConfig)
	}
	return nil
}

// StartCompaction launches a background goroutine that periodically compacts the DB.
// Stops when ctx is cancelled. Must be called after Restore().
func (m *Manager) StartCompaction(ctx context.Context, config CompactionConfig) error {
	if err := config.Validate(); err != nil {
		return err
	}
	// Delete receipts share the terminal-command retention window so a
	// replayable delete outcome never outlives the commands it summarizes.
	m.mu.Lock()
	m.receiptTTL = config.CommandMaxAge
	m.mu.Unlock()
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
	return nil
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
		totalDeleted += purge.Rows
	}

	opCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	receipts, err := m.store.PruneDeleteReceipts(opCtx)
	cancel()
	if err != nil {
		m.logger.Error("prune delete receipts", "error", err)
	} else {
		totalDeleted += receipts
	}

	if totalDeleted > 1000 {
		opCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
		if err := m.store.Vacuum(opCtx); err != nil {
			m.logger.Error("vacuum", "error", err)
		} else if m.vacuumHook != nil {
			m.vacuumHook()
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
			"purged_rows", purge.Rows,
			"pruned_receipts", receipts,
			"total_deleted", totalDeleted,
		)
	}
}
