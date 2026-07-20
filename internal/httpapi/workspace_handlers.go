package httpapi

import (
	"net/http"
	"path/filepath"

	"acp2api/internal/domain"
)

type createWorkspaceRequest struct {
	RootPath string `json:"rootPath"`
}

func (s *Server) createWorkspace(writer http.ResponseWriter, request *http.Request) {
	var body createWorkspaceRequest
	if apiError := DecodeJSON(request, &body); apiError != nil {
		WriteError(writer, apiError)
		return
	}
	if !filepath.IsAbs(body.RootPath) {
		WriteError(writer, BadRequest("rootPath must be absolute"))
		return
	}
	workspace, err := s.manager.CreateWorkspace(request.Context(), body.RootPath)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusCreated, workspaceResponse(workspace))
}

func (s *Server) listWorkspaces(writer http.ResponseWriter, request *http.Request) {
	workspaces, err := s.manager.ListWorkspaces(request.Context())
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	response := make([]workspaceDTO, 0, len(workspaces))
	for _, workspace := range workspaces {
		response = append(response, workspaceResponse(workspace))
	}
	WriteJSON(writer, http.StatusOK, map[string]any{"workspaces": response})
}

func (s *Server) getWorkspace(writer http.ResponseWriter, request *http.Request) {
	id, err := domain.ParseWorkspaceID(request.PathValue("workspaceID"))
	if err != nil {
		WriteError(writer, BadRequest("invalid workspace ID"))
		return
	}
	workspace, err := s.manager.GetWorkspace(request.Context(), id)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusOK, workspaceResponse(workspace))
}

func (s *Server) deleteWorkspace(writer http.ResponseWriter, request *http.Request) {
	id, err := domain.ParseWorkspaceID(request.PathValue("workspaceID"))
	if err != nil {
		WriteError(writer, BadRequest("invalid workspace ID"))
		return
	}
	if err := s.manager.DeleteWorkspace(request.Context(), id); err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}
