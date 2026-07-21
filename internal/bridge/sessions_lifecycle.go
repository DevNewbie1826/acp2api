package bridge

import (
	"context"
	"fmt"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) Cancel(ctx context.Context, id domain.SessionID, idempotencyKey string) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	value, err := m.store.GetSession(ctx, id)
	if err != nil {
		return err
	}
	runtime, err := m.liveRuntime(value.RuntimeID())
	if err != nil {
		return err
	}
	started, err := m.beginSideEffect(ctx, id, domain.CommandKindCancel, idempotencyKey)
	if err != nil {
		return err
	}
	if started.Existing {
		return existingCommandOutcome(started)
	}
	command := started.Command
	requestCtx, cancel := acpActionContext(ctx)
	defer cancel()
	if err := runtime.client.Notify(requestCtx, "session/cancel", acp.SessionIDParams{SessionID: value.ACPSessionID().String()}); err != nil {
		m.failCommand(ctx, command)
		return err
	}
	if _, err := m.appendStatus(ctx, id, session.EventTurn, "cancelling"); err != nil {
		m.failCommand(ctx, command)
		return err
	}
	return m.succeedCommand(ctx, command, 202)
}

func (m *Manager) CloseSession(ctx context.Context, id domain.SessionID, idempotencyKey string) error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	value, err := m.store.GetSession(ctx, id)
	if err != nil {
		return err
	}
	runtime, err := m.liveRuntime(value.RuntimeID())
	if err != nil {
		return err
	}
	if !runtime.value.Capabilities().Close {
		return fmt.Errorf("%w: runtime does not support session close", domain.ErrUnsupported)
	}
	started, err := m.beginSideEffect(ctx, id, domain.CommandKindClose, idempotencyKey)
	if err != nil {
		return err
	}
	if started.Existing {
		return existingCommandOutcome(started)
	}
	command := started.Command
	requestCtx, cancel := acpActionContext(ctx)
	defer cancel()
	if err := runtime.client.Request(requestCtx, "session/close", acp.SessionIDParams{SessionID: value.ACPSessionID().String()}, nil); err != nil {
		m.failCommand(ctx, command)
		return err
	}
	closed, err := value.WithStatus(domain.SessionStatusClosed, m.clock.Now())
	if err != nil {
		m.failCommand(ctx, command)
		return err
	}
	if err := m.store.UpdateSession(ctx, closed); err != nil {
		m.failCommand(ctx, command)
		return err
	}
	_, err = m.appendStatus(ctx, id, session.EventTurn, domain.SessionStatusClosed.String())
	if err != nil {
		m.failCommand(ctx, command)
		return err
	}
	return m.succeedCommand(ctx, command, 204)
}
