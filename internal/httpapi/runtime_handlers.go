package httpapi

import (
	"net/http"

	"acp2api/internal/bridge"
	"acp2api/internal/domain"
)

type createRuntimeRequest struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

func (s *Server) createRuntime(writer http.ResponseWriter, request *http.Request) {
	var body createRuntimeRequest
	if apiError := DecodeJSON(request, &body); apiError != nil {
		WriteError(writer, apiError)
		return
	}
	runtime, err := s.manager.CreateRuntime(request.Context(), bridge.CreateRuntime{
		Command: body.Command,
		Args:    body.Args,
	})
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusCreated, runtimeResponse(runtime))
}

func (s *Server) listRuntimes(writer http.ResponseWriter, request *http.Request) {
	runtimes, err := s.manager.ListRuntimes(request.Context())
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	response := make([]runtimeDTO, 0, len(runtimes))
	for _, runtime := range runtimes {
		response = append(response, runtimeResponse(runtime))
	}
	WriteJSON(writer, http.StatusOK, map[string]any{"runtimes": response})
}

func (s *Server) getRuntime(writer http.ResponseWriter, request *http.Request) {
	id, err := domain.ParseRuntimeID(request.PathValue("runtimeID"))
	if err != nil {
		WriteError(writer, BadRequest("invalid runtime ID"))
		return
	}
	runtime, err := s.manager.GetRuntime(request.Context(), id)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusOK, runtimeResponse(runtime))
}

func (s *Server) restartRuntime(writer http.ResponseWriter, request *http.Request) {
	id, err := domain.ParseRuntimeID(request.PathValue("runtimeID"))
	if err != nil {
		WriteError(writer, BadRequest("invalid runtime ID"))
		return
	}
	runtime, err := s.manager.RestartRuntime(request.Context(), id)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusOK, runtimeResponse(runtime))
}

func (s *Server) deleteRuntime(writer http.ResponseWriter, request *http.Request) {
	id, err := domain.ParseRuntimeID(request.PathValue("runtimeID"))
	if err != nil {
		WriteError(writer, BadRequest("invalid runtime ID"))
		return
	}
	if err := s.manager.DeleteRuntime(request.Context(), id); err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}
