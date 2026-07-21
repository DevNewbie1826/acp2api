package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// APIError is an error response returned by the acp2api server.
type APIError struct {
	// Status is the HTTP status code of the response.
	Status int
	// Code is the machine-readable error code (e.g. "not_found").
	Code string
	// Message is the human-readable error message.
	Message string
}

// Error implements the error interface.
func (e *APIError) Error() string {
	if e == nil {
		return "api error: <nil>"
	}
	if e.Code != "" {
		return fmt.Sprintf("api error: status=%d code=%s message=%s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("api error: status=%d message=%s", e.Status, e.Message)
}

// IsCode reports whether err is an *APIError carrying the given code.
func IsCode(err error, code string) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		return apiErr.Code == code
	}
	return false
}

// decodeAPIError reads the server error envelope
// ({"error":{"code":"...","message":"..."}}) from resp and returns it as an
// *APIError.
func decodeAPIError(resp *http.Response) error {
	data, err := io.ReadAll(resp.Body)
	apiErr := &APIError{Status: resp.StatusCode}
	if err != nil {
		// The response was interrupted before the error envelope arrived;
		// keep both the API classification and the transport failure
		// reachable through errors.As/Is.
		apiErr.Message = resp.Status
		return errors.Join(apiErr, fmt.Errorf("client: read error body: %w", err))
	}
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(data, &envelope) == nil {
		apiErr.Code = envelope.Error.Code
		apiErr.Message = envelope.Error.Message
	}
	if apiErr.Message == "" {
		apiErr.Message = strings.TrimSpace(string(data))
	}
	if apiErr.Message == "" {
		apiErr.Message = resp.Status
	}
	return apiErr
}
