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

func (m *Manager) Prompt(ctx context.Context, id domain.SessionID, text, idempotencyKey string) (PromptResult, error) {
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
		return PromptResult{CommandID: started.Command.ID(), Existing: true}, nil
	}
	if _, err := m.appendStatus(ctx, id, session.EventTurn, domain.CommandStatusRunning.String()); err != nil {
		return PromptResult{}, err
	}
	active, err := value.WithStatus(domain.SessionStatusActive, m.clock.Now())
	if err == nil {
		_ = m.store.UpdateSession(ctx, active)
	}
	call, err := runtime.client.StartRequest("session/prompt", acp.SessionPromptParams{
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
	value, err := m.store.GetSession(ctx, id)
	if err != nil {
		return err
	}
	runtime, err := m.liveRuntime(value.RuntimeID())
	if err != nil {
		return err
	}
	command, existing, err := m.beginSideEffect(ctx, id, domain.CommandKindCancel, idempotencyKey)
	if err != nil || existing {
		return err
	}
	if err := runtime.client.Notify(ctx, "session/cancel", acp.SessionIDParams{SessionID: value.ACPSessionID().String()}); err != nil {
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
	command, existing, err := m.beginSideEffect(ctx, id, domain.CommandKindClose, idempotencyKey)
	if err != nil || existing {
		return err
	}
	if err := runtime.client.Request(ctx, "session/close", acp.SessionIDParams{SessionID: value.ACPSessionID().String()}, nil); err != nil {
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
	existing, err := m.store.GetCommandByKey(ctx, id, idempotencyKey)
	if err == nil && existing.Command.Kind() == domain.CommandKindDelete {
		if existing.Command.Status() == domain.CommandStatusSucceeded {
			return nil
		}
		if existing.Command.Status() == domain.CommandStatusDispatching || existing.Command.Status() == domain.CommandStatusRunning {
			return fmt.Errorf("%w: session deletion is in progress", domain.ErrConflict)
		}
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
		return nil
	}
	if err := runtime.client.Request(ctx, "session/delete", acp.SessionIDParams{SessionID: value.ACPSessionID().String()}, nil); err != nil {
		failed, updateErr := command.WithStatus(domain.CommandStatusFailed, m.clock.Now())
		if updateErr == nil {
			_ = m.store.UpdateCommand(ctx, failed, 502, nil)
		}
		return err
	}
	event, err := m.store.TombstoneSession(ctx, id, &commandID)
	if err != nil {
		return err
	}
	m.hub.Publish(id, event)
	succeeded, updateErr := command.WithStatus(domain.CommandStatusSucceeded, m.clock.Now())
	if updateErr == nil {
		_ = m.store.UpdateCommand(ctx, succeeded, 204, nil)
	}
	return nil
}

func (m *Manager) executePrompt(command domain.Command, call *acp.RequestCall) {
	context, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var result acp.SessionPromptResult
	err := call.Await(context, &result)
	status := domain.CommandStatusSucceeded
	turnState := "completed"
	responseStatus := 200
	if err != nil {
		status = domain.CommandStatusFailed
		turnState = "failed"
		responseStatus = 502
	} else if result.StopReason == "cancelled" {
		status = domain.CommandStatusCancelled
		turnState = "cancelled"
	}
	updated, updateErr := command.WithStatus(status, m.clock.Now())
	if updateErr == nil {
		_ = m.store.UpdateCommand(context, updated, responseStatus, nil)
	}
	if _, appendErr := m.appendStatus(context, command.SessionID(), session.EventTurn, turnState); appendErr != nil {
		m.logger.Error("record prompt completion", "command_id", command.ID(), "error", appendErr)
	}
	current, getErr := m.store.GetSession(context, command.SessionID())
	if getErr == nil {
		idle, idleErr := current.WithStatus(domain.SessionStatusIdle, m.clock.Now())
		if idleErr == nil {
			_ = m.store.UpdateSession(context, idle)
		}
	}
}
