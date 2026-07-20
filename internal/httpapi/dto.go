package httpapi

import (
	"time"

	"acp2api/internal/bridge"
	"acp2api/internal/domain"
	"acp2api/internal/session"
)

type workspaceDTO struct {
	ID        string    `json:"id"`
	RootPath  string    `json:"rootPath"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type runtimeDTO struct {
	ID           string              `json:"id"`
	Command      string              `json:"command"`
	Args         []string            `json:"args"`
	Status       string              `json:"status"`
	Generation   uint64              `json:"generation"`
	Capabilities domain.Capabilities `json:"capabilities"`
	CreatedAt    time.Time           `json:"createdAt"`
	UpdatedAt    time.Time           `json:"updatedAt"`
}

type sessionDTO struct {
	ID          string             `json:"id"`
	WorkspaceID string             `json:"workspaceId"`
	RuntimeID   string             `json:"runtimeId"`
	Status      string             `json:"status"`
	Revision    uint64             `json:"revision"`
	Projection  session.Projection `json:"projection"`
	CreatedAt   time.Time          `json:"createdAt"`
	UpdatedAt   time.Time          `json:"updatedAt"`
}

func workspaceResponse(value domain.Workspace) workspaceDTO {
	return workspaceDTO{
		ID:        value.ID().String(),
		RootPath:  value.RootPath(),
		CreatedAt: value.CreatedAt(),
		UpdatedAt: value.UpdatedAt(),
	}
}

func runtimeResponse(value domain.Runtime) runtimeDTO {
	return runtimeDTO{
		ID:           value.ID().String(),
		Command:      value.Command(),
		Args:         value.Args(),
		Status:       value.Status().String(),
		Generation:   value.Generation(),
		Capabilities: value.Capabilities(),
		CreatedAt:    value.CreatedAt(),
		UpdatedAt:    value.UpdatedAt(),
	}
}

func sessionResponse(value bridge.Snapshot) sessionDTO {
	return sessionDTO{
		ID:          value.Session.ID().String(),
		WorkspaceID: value.Session.WorkspaceID().String(),
		RuntimeID:   value.Session.RuntimeID().String(),
		Status:      value.Session.Status().String(),
		Revision:    value.Projection.Revision,
		Projection:  value.Projection,
		CreatedAt:   value.Session.CreatedAt(),
		UpdatedAt:   value.Session.UpdatedAt(),
	}
}
