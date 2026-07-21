package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) Prompt(ctx context.Context, id domain.SessionID, text, idempotencyKey string) (PromptResult, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	value, err := m.store.GetSession(ctx, id)
	if err != nil {
		return PromptResult{}, err
	}
	if value.Status() == domain.SessionStatusUnavailable || value.Status() == domain.SessionStatusRecovering {
		return PromptResult{}, fmt.Errorf("%w: session is not available on its runtime", domain.ErrConflict)
	}
	if value.Status() == domain.SessionStatusClosed || value.Status() == domain.SessionStatusDeleting {
		return PromptResult{}, fmt.Errorf("%w: session is closed", domain.ErrConflict)
	}
	runtime, err := m.liveRuntime(value.RuntimeID())
	if err != nil {
		return PromptResult{}, err
	}
	commandID, err := domain.NewCommandID()
	if err != nil {
		return PromptResult{}, err
	}
	now := m.clock.Now()
	command, err := domain.NewCommand(
		commandID,
		id,
		domain.CommandKindPrompt,
		domain.CommandStatusDispatching,
		idempotencyKey,
		hashText(text),
		now,
		now,
	)
	if err != nil {
		return PromptResult{}, err
	}
	started, err := m.store.BeginCommand(ctx, command)
	if err != nil {
		return PromptResult{}, err
	}
	if started.Existing {
		if err := existingCommandOutcome(started); err != nil {
			return PromptResult{}, err
		}
		return PromptResult{CommandID: started.Command.ID(), Existing: true}, nil
	}
	if _, err := m.appendStatus(ctx, id, session.EventTurn, domain.CommandStatusRunning.String()); err != nil {
		m.failCommand(ctx, command)
		return PromptResult{}, err
	}
	active, err := value.WithStatus(domain.SessionStatusActive, m.clock.Now())
	if err != nil {
		m.failCommand(ctx, command)
		return PromptResult{}, err
	}
	if err := m.store.UpdateSession(ctx, active); err != nil {
		m.failCommand(ctx, command)
		return PromptResult{}, err
	}
	dispatch, cancel := acpActionContext(ctx)
	defer cancel()
	call, err := runtime.client.StartRequest(dispatch, "session/prompt", acp.SessionPromptParams{
		SessionID: value.ACPSessionID().String(),
		Prompt:    []acp.ContentBlock{{Type: "text", Text: text}},
	})
	if err != nil {
		m.failCommand(ctx, command)
		_, _ = m.appendStatus(ctx, id, session.EventTurn, "failed")
		return PromptResult{}, err
	}
	go m.executePrompt(command, call)
	return PromptResult{CommandID: command.ID()}, nil
}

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
	// Publish deletion event to SSE subscribers BEFORE removing data
	deletedEvent := session.Event{
		Revision: value.Revision() + 1,
		Type:     session.EventSessionDeleted,
		Payload:  json.RawMessage(`{}`),
	}
	m.hub.Publish(id, deletedEvent)
	// Hard-delete session and all children
	if _, err := m.store.HardDeleteSession(durable, id); err != nil {
		m.logger.Error("hard delete session after ACP deletion", "session_id", id, "error", err)
		return fmt.Errorf("delete session data: %w", err)
	}
	return nil
}
