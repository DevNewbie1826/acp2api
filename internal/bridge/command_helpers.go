package bridge

import (
	"context"
	"fmt"
	"time"

	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func (m *Manager) appendStatus(ctx context.Context, id domain.SessionID, kind session.EventType, status string) (session.Event, error) {
	entry := m.acquireDeliveryLock(id)
	defer m.releaseDeliveryLock(id, entry)
	return m.appendStatusLocked(ctx, id, kind, status)
}

// appendStatusLocked appends a status event and publishes it. Callers MUST
// hold the session delivery lock.
func (m *Manager) appendStatusLocked(ctx context.Context, id domain.SessionID, kind session.EventType, status string) (session.Event, error) {
	payload, err := session.EncodePayload(map[string]string{"status": status})
	if err != nil {
		return session.Event{}, err
	}
	event, _, err := m.store.AppendEvent(ctx, id, kind, payload)
	if err != nil {
		return session.Event{}, err
	}
	m.hub.Publish(id, event)
	return event, nil
}

func (m *Manager) beginSideEffect(ctx context.Context, sessionID domain.SessionID, kind domain.CommandKind, key string) (store.CommandResult, error) {
	id, err := domain.NewCommandID()
	if err != nil {
		return store.CommandResult{}, err
	}
	now := m.clock.Now()
	command, err := domain.NewCommand(
		id,
		sessionID,
		kind,
		domain.CommandStatusDispatching,
		key,
		hashText(kind.String()+":"+sessionID.String()),
		now,
		now,
	)
	if err != nil {
		return store.CommandResult{}, err
	}
	result, err := m.store.BeginCommand(ctx, command)
	if err != nil {
		return store.CommandResult{}, err
	}
	return result, nil
}

func existingCommandOutcome(result store.CommandResult) error {
	switch result.Command.Status() {
	case domain.CommandStatusSucceeded:
		return nil
	case domain.CommandStatusQueued, domain.CommandStatusDispatching, domain.CommandStatusRunning:
		return fmt.Errorf("%w: command is in progress", domain.ErrConflict)
	default:
		return fmt.Errorf("%w: prior command ended as %s", domain.ErrConflict, result.Command.Status())
	}
}

func (m *Manager) succeedCommand(ctx context.Context, command domain.Command, status int) error {
	updated, err := command.WithStatus(domain.CommandStatusSucceeded, m.clock.Now())
	if err != nil {
		return err
	}
	durable, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return m.store.UpdateCommand(durable, updated, status, nil)
}

func (m *Manager) failCommand(_ context.Context, command domain.Command) {
	updated, err := command.WithStatus(domain.CommandStatusFailed, m.clock.Now())
	if err != nil {
		return
	}
	durable, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.store.UpdateCommand(durable, updated, 502, nil); err != nil {
		m.logger.Error("fail command transition", "command_id", command.ID(), "error", err)
		recoveryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if recoveryErr := m.store.MarkCommandRecoveryRequired(recoveryCtx, command.ID()); recoveryErr != nil {
			m.logger.Error("mark failed command recovery required", "command_id", command.ID(), "error", recoveryErr)
		}
	}
}
