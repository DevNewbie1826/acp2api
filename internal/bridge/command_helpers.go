package bridge

import (
	"context"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) appendStatus(ctx context.Context, id domain.SessionID, kind session.EventType, status string) (session.Event, error) {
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

func (m *Manager) beginSideEffect(ctx context.Context, sessionID domain.SessionID, kind domain.CommandKind, key string) (domain.Command, bool, error) {
	id, err := domain.NewCommandID()
	if err != nil {
		return domain.Command{}, false, err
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
		return domain.Command{}, false, err
	}
	result, err := m.store.BeginCommand(ctx, command)
	if err != nil {
		return domain.Command{}, false, err
	}
	return result.Command, result.Existing, nil
}

func (m *Manager) succeedCommand(ctx context.Context, command domain.Command, status int) error {
	updated, err := command.WithStatus(domain.CommandStatusSucceeded, m.clock.Now())
	if err != nil {
		return err
	}
	return m.store.UpdateCommand(ctx, updated, status, nil)
}

func (m *Manager) failCommand(ctx context.Context, command domain.Command) {
	updated, err := command.WithStatus(domain.CommandStatusFailed, m.clock.Now())
	if err == nil {
		_ = m.store.UpdateCommand(ctx, updated, 502, nil)
	}
}
