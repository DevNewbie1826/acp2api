package bridge

import (
	"context"
	"fmt"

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
