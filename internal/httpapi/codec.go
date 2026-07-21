package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
)

func DecodeJSON(request *http.Request, destination any) *Error {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return &Error{
			Status:  http.StatusUnsupportedMediaType,
			Code:    "content_type_required",
			Message: "Content-Type must be application/json",
		}
	}

	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return RequestTooLarge(maxBytesErr.Limit)
		}
		return BadRequest("request body must be one valid JSON object")
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return RequestTooLarge(maxBytesErr.Limit)
		}
		return BadRequest("request body must contain one JSON object")
	}
	return nil
}

func IdempotencyKey(request *http.Request) (string, *Error) {
	key := strings.TrimSpace(request.Header.Get("Idempotency-Key"))
	if key == "" {
		return "", MissingIdempotencyKey()
	}
	if strings.ContainsAny(key, "\r\n") {
		return "", BadRequest("Idempotency-Key must not contain control characters")
	}
	if len(key) > 256 {
		return "", BadRequest("Idempotency-Key must be at most 256 bytes")
	}
	return key, nil
}
