package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"

	"acp2api/internal/acp"
	"acp2api/internal/bridge"
	"acp2api/internal/domain"
)

type Server struct {
	manager *bridge.Manager
	logger  *slog.Logger
}

const maxRequestBodyBytes = 1 << 20

func NewServer(manager *bridge.Manager, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return &Server{manager: manager, logger: logger}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)

	mux.HandleFunc("POST /v1/workspaces", s.createWorkspace)
	mux.HandleFunc("GET /v1/workspaces", s.listWorkspaces)
	mux.HandleFunc("GET /v1/workspaces/{workspaceID}", s.getWorkspace)
	mux.HandleFunc("DELETE /v1/workspaces/{workspaceID}", s.deleteWorkspace)

	mux.HandleFunc("POST /v1/runtimes", s.createRuntime)
	mux.HandleFunc("GET /v1/runtimes", s.listRuntimes)
	mux.HandleFunc("GET /v1/runtimes/{runtimeID}", s.getRuntime)
	mux.HandleFunc("POST /v1/runtimes/{runtimeID}/restart", s.restartRuntime)
	mux.HandleFunc("DELETE /v1/runtimes/{runtimeID}", s.deleteRuntime)

	mux.HandleFunc("POST /v1/sessions", s.createSession)
	mux.HandleFunc("GET /v1/sessions", s.listSessions)
	mux.HandleFunc("GET /v1/sessions/{sessionID}", s.getSession)
	mux.HandleFunc("GET /v1/sessions/{sessionID}/events", s.sessionEvents)
	mux.HandleFunc("POST /v1/sessions/{sessionID}/prompts", s.promptSession)
	mux.HandleFunc("POST /v1/sessions/{sessionID}/cancel", s.cancelSession)
	mux.HandleFunc("POST /v1/sessions/{sessionID}/close", s.closeSession)
	mux.HandleFunc("DELETE /v1/sessions/{sessionID}", s.deleteSession)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Body != nil {
			request.Body = http.MaxBytesReader(writer, request.Body, maxRequestBodyBytes)
		}
		mux.ServeHTTP(writer, request)
	})
}

func (s *Server) health(writer http.ResponseWriter, _ *http.Request) {
	WriteJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) writeBridgeError(writer http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrDeleted):
		WriteError(writer, NotFound("resource not found"))
	case errors.Is(err, domain.ErrBusy), errors.Is(err, domain.ErrConflict):
		WriteError(writer, Conflict(err.Error()))
	case errors.Is(err, domain.ErrUnsupported):
		WriteError(writer, Unsupported(err.Error()))
	case errors.Is(err, acp.ErrRemote), errors.Is(err, acp.ErrClosed), errors.Is(err, acp.ErrMalformed):
		WriteError(writer, &Error{
			Status:  http.StatusBadGateway,
			Code:    "acp_unavailable",
			Message: "ACP runtime is unavailable",
		})
	case errors.Is(err, context.DeadlineExceeded):
		WriteError(writer, &Error{
			Status:  http.StatusGatewayTimeout,
			Code:    "acp_timeout",
			Message: "ACP runtime did not respond in time",
		})
	case errors.Is(err, domain.ErrInvalidID),
		errors.Is(err, domain.ErrInvalidWorkspace),
		errors.Is(err, domain.ErrInvalidRuntime),
		errors.Is(err, domain.ErrInvalidSession),
		errors.Is(err, domain.ErrInvalidCommand),
		errors.Is(err, domain.ErrInvalidStatus):
		WriteError(writer, BadRequest(err.Error()))
	default:
		s.logger.Error("API request failed", "error", err)
		WriteError(writer, &Error{
			Status:  http.StatusInternalServerError,
			Code:    "internal_error",
			Message: "internal server error",
		})
	}
}
