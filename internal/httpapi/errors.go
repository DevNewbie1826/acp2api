package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
)

type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string {
	return e.Code + ": " + e.Message
}

func WriteError(writer http.ResponseWriter, apiError *Error) {
	WriteJSON(writer, apiError.Status, map[string]any{
		"error": map[string]string{
			"code":    apiError.Code,
			"message": apiError.Message,
		},
	})
}

func WriteJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func BadRequest(message string) *Error {
	return &Error{Status: http.StatusBadRequest, Code: "bad_request", Message: message}
}

func NotFound(message string) *Error {
	return &Error{Status: http.StatusNotFound, Code: "not_found", Message: message}
}

func Conflict(message string) *Error {
	return &Error{Status: http.StatusConflict, Code: "conflict", Message: message}
}

func Unsupported(message string) *Error {
	return &Error{Status: http.StatusFailedDependency, Code: "unsupported_capability", Message: message}
}

func MissingIdempotencyKey() *Error {
	return &Error{Status: http.StatusPreconditionRequired, Code: "idempotency_key_required", Message: "Idempotency-Key header is required"}
}

func RequestTooLarge(limit int64) *Error {
	return &Error{
		Status:  http.StatusRequestEntityTooLarge,
		Code:    "request_too_large",
		Message: fmt.Sprintf("request body exceeds %d bytes", limit),
	}
}
