package bridge

import (
	"context"
	"time"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func (m *Manager) executePrompt(command domain.Command, call *acp.RequestCall) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var result acp.SessionPromptResult
	err := call.Await(ctx, &result)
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
		if err := m.store.UpdateCommand(ctx, updated, responseStatus, nil); err != nil {
			recoveryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if recoveryErr := m.store.MarkCommandRecoveryRequired(recoveryCtx, command.ID()); recoveryErr != nil {
				m.logger.Error("mark terminal command recovery required", "command_id", command.ID(), "error", recoveryErr)
			}
		}
	}
	if _, appendErr := m.appendStatus(ctx, command.SessionID(), session.EventTurn, turnState); appendErr != nil {
		m.logger.Error("record prompt completion", "command_id", command.ID(), "error", appendErr)
	}
	current, getErr := m.store.GetSession(ctx, command.SessionID())
	if getErr == nil && current.Status() == domain.SessionStatusActive {
		idle, idleErr := current.WithStatus(domain.SessionStatusIdle, m.clock.Now())
		if idleErr == nil {
			_ = m.store.UpdateSession(ctx, idle)
		}
	}
}
