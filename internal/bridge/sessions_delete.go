package bridge

import (
	"context"
	"errors"
	"fmt"
	"time"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) DeleteSession(ctx context.Context, id domain.SessionID, idempotencyKey string) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	existing, err := m.store.GetCommandByKey(ctx, id, idempotencyKey)
	if err == nil && existing.Command.Kind() == domain.CommandKindDelete {
		return existingCommandOutcome(existing)
	}
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return err
	}
	// A successful delete hard-deletes its commands, so a retry after a lost
	// 204 response replays from the standalone receipt instead of the session.
	if status, receiptErr := m.store.GetDeleteReceipt(ctx, id, idempotencyKey); receiptErr == nil {
		m.pruneDeleteReceipts()
		if status == 204 {
			return nil
		}
		return fmt.Errorf("%w: prior delete ended with status %d", domain.ErrConflict, status)
	} else if !errors.Is(receiptErr, domain.ErrNotFound) {
		return receiptErr
	}
	value, err := m.store.GetSession(ctx, id)
	if err != nil {
		return err
	}
	runtime, err := m.liveRuntime(value.RuntimeID())
	if err != nil {
		return err
	}
	if !runtime.value.Capabilities().Delete {
		return fmt.Errorf("%w: runtime does not support session delete", domain.ErrUnsupported)
	}
	commandID, err := domain.NewCommandID()
	if err != nil {
		return err
	}
	now := m.clock.Now()
	command, err := domain.NewCommand(
		commandID,
		id,
		domain.CommandKindDelete,
		domain.CommandStatusDispatching,
		idempotencyKey,
		hashText("delete:"+id.String()),
		now,
		now,
	)
	if err != nil {
		return err
	}
	started, err := m.store.BeginCommand(ctx, command)
	if err != nil {
		return err
	}
	if started.Existing {
		return existingCommandOutcome(started)
	}
	requestCtx, cancel := acpActionContext(ctx)
	defer cancel()
	if err := runtime.client.Request(requestCtx, "session/delete", acp.SessionIDParams{SessionID: value.ACPSessionID().String()}, nil); err != nil {
		m.failCommand(ctx, command)
		return err
	}
	durable, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The store reads the current revision, records the delete receipt, and
	// hard-deletes the session subtree atomically, returning the deletion event
	// at currentRevision+1. Publishing only after commit avoids stale revisions
	// and never announces a deletion whose local persistence failed.
	m.mu.RLock()
	ttl := m.receiptTTL
	m.mu.RUnlock()
	deletedEvent, err := m.store.HardDeleteSessionWithReceipt(durable, id, idempotencyKey, 204, ttl)
	if err != nil {
		m.recoverFailedDelete(id, command, err)
		return fmt.Errorf("delete session data: %w", err)
	}
	entry := m.acquireDeliveryLock(id)
	m.hub.PublishTerminal(id, deletedEvent)
	m.releaseDeliveryLock(id, entry)
	m.pruneDeleteReceipts()
	return nil
}

// recoverFailedDelete restores the prior recovery sequence after the ACP
// delete succeeded but local persistence failed: mark the session unavailable,
// best-effort record a reconciliation marker, and terminalize the command.
// The delivery lock is held around the append+publish so the reconciliation
// marker is serialized with any concurrent delivery on this session.
func (m *Manager) recoverFailedDelete(id domain.SessionID, command domain.Command, cause error) {
	m.logger.Error("hard delete session after ACP deletion", "session_id", id, "error", cause)
	recoveryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if value, err := m.store.GetSession(recoveryCtx, id); err == nil {
		m.markUnavailable(recoveryCtx, value)
		entry := m.acquireDeliveryLock(id)
		_, appendErr := m.appendStatusLocked(recoveryCtx, id, session.EventRuntime, "reconciliation_required")
		m.releaseDeliveryLock(id, entry)
		if appendErr != nil {
			m.logger.Warn("record delete reconciliation marker", "session_id", id, "error", appendErr)
		}
	}
	m.failCommand(recoveryCtx, command)
}

func (m *Manager) pruneDeleteReceipts() {
	pruneCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := m.store.PruneDeleteReceipts(pruneCtx); err != nil {
		m.logger.Warn("prune delete receipts", "error", err)
	}
}
