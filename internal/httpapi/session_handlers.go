package httpapi

import (
	"net/http"
	"strings"

	"acp2api/internal/bridge"
	"acp2api/internal/domain"
	"acp2api/internal/store"
)

type createSessionRequest struct {
	RuntimeID   string `json:"runtimeId"`
	WorkspaceID string `json:"workspaceId"`
}

type promptRequest struct {
	Text string `json:"text"`
}

func (s *Server) createSession(writer http.ResponseWriter, request *http.Request) {
	var body createSessionRequest
	if apiError := DecodeJSON(request, &body); apiError != nil {
		WriteError(writer, apiError)
		return
	}
	runtimeID, err := domain.ParseRuntimeID(body.RuntimeID)
	if err != nil {
		WriteError(writer, BadRequest("invalid runtimeId"))
		return
	}
	workspaceID, err := domain.ParseWorkspaceID(body.WorkspaceID)
	if err != nil {
		WriteError(writer, BadRequest("invalid workspaceId"))
		return
	}
	value, err := s.manager.CreateSession(request.Context(), bridge.CreateSession{
		RuntimeID:   runtimeID,
		WorkspaceID: workspaceID,
	})
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	snapshot, err := s.manager.GetSession(request.Context(), value.ID())
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusCreated, sessionResponse(snapshot))
}

func (s *Server) listSessions(writer http.ResponseWriter, request *http.Request) {
	filter, apiError := sessionFilter(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	sessions, err := s.manager.ListSessions(request.Context(), filter)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	response := make([]sessionDTO, 0, len(sessions))
	for _, value := range sessions {
		snapshot, err := s.manager.GetSession(request.Context(), value.ID())
		if err != nil {
			s.writeBridgeError(writer, err)
			return
		}
		response = append(response, sessionResponse(snapshot))
	}
	WriteJSON(writer, http.StatusOK, map[string]any{"sessions": response})
}

func (s *Server) getSession(writer http.ResponseWriter, request *http.Request) {
	id, apiError := sessionID(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	snapshot, err := s.manager.GetSession(request.Context(), id)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusOK, sessionResponse(snapshot))
}

func (s *Server) promptSession(writer http.ResponseWriter, request *http.Request) {
	id, apiError := sessionID(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	key, apiError := IdempotencyKey(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	var body promptRequest
	if apiError := DecodeJSON(request, &body); apiError != nil {
		WriteError(writer, apiError)
		return
	}
	if strings.TrimSpace(body.Text) == "" {
		WriteError(writer, BadRequest("text must not be blank"))
		return
	}
	result, err := s.manager.Prompt(request.Context(), id, body.Text, key)
	if err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusAccepted, map[string]any{
		"commandId": result.CommandID.String(),
		"existing":  result.Existing,
	})
}

func (s *Server) cancelSession(writer http.ResponseWriter, request *http.Request) {
	id, apiError := sessionID(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	key, apiError := IdempotencyKey(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	if err := s.manager.Cancel(request.Context(), id, key); err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	WriteJSON(writer, http.StatusAccepted, map[string]string{"status": "cancelling"})
}

func (s *Server) closeSession(writer http.ResponseWriter, request *http.Request) {
	id, apiError := sessionID(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	key, apiError := IdempotencyKey(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	if err := s.manager.CloseSession(request.Context(), id, key); err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteSession(writer http.ResponseWriter, request *http.Request) {
	id, apiError := sessionID(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	key, apiError := IdempotencyKey(request)
	if apiError != nil {
		WriteError(writer, apiError)
		return
	}
	if err := s.manager.DeleteSession(request.Context(), id, key); err != nil {
		s.writeBridgeError(writer, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}

func sessionID(request *http.Request) (domain.SessionID, *Error) {
	id, err := domain.ParseSessionID(request.PathValue("sessionID"))
	if err != nil {
		return "", BadRequest("invalid session ID")
	}
	return id, nil
}

func sessionFilter(request *http.Request) (store.SessionFilter, *Error) {
	var filter store.SessionFilter
	if raw := request.URL.Query().Get("workspaceId"); raw != "" {
		id, err := domain.ParseWorkspaceID(raw)
		if err != nil {
			return store.SessionFilter{}, BadRequest("invalid workspaceId")
		}
		filter.WorkspaceID = &id
	}
	if raw := request.URL.Query().Get("runtimeId"); raw != "" {
		id, err := domain.ParseRuntimeID(raw)
		if err != nil {
			return store.SessionFilter{}, BadRequest("invalid runtimeId")
		}
		filter.RuntimeID = &id
	}
	return filter, nil
}
