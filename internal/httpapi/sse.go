package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

type SSEWriter struct {
	writer http.ResponseWriter
}

func NewSSEWriter(writer http.ResponseWriter) (*SSEWriter, *Error) {
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-cache")
	writer.Header().Set("Connection", "keep-alive")
	controller := http.NewResponseController(writer)
	if err := controller.Flush(); err != nil {
		return nil, &Error{
			Status:  http.StatusInternalServerError,
			Code:    "stream_unsupported",
			Message: "response does not support streaming",
		}
	}
	return &SSEWriter{writer: writer}, nil
}

func (writer *SSEWriter) Send(event, id string, data any) error {
	if strings.ContainsAny(event, "\r\n") || strings.ContainsAny(id, "\r\n") {
		return fmt.Errorf("SSE event and id must not contain line breaks")
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("marshal SSE data: %w", err)
	}
	if id != "" {
		if _, err := fmt.Fprintf(writer.writer, "id: %s\n", id); err != nil {
			return err
		}
	}
	if event != "" {
		if _, err := fmt.Fprintf(writer.writer, "event: %s\n", event); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(writer.writer, "data: %s\n\n", encoded); err != nil {
		return err
	}
	if err := http.NewResponseController(writer.writer).Flush(); err != nil {
		return fmt.Errorf("flush SSE event: %w", err)
	}
	return nil
}
