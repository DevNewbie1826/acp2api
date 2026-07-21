package httpapi_test

import (
	"net/http/httptest"
	"testing"

	"acp2api/internal/httpapi"
)

func TestSSEWriterSendsValidFrame(t *testing.T) {
	recorder := httptest.NewRecorder()
	writer, apiError := httpapi.NewSSEWriter(recorder)
	if apiError != nil {
		t.Fatalf("new writer: %v", apiError)
	}
	if err := writer.Send("session.update", "7", map[string]string{"text": "hello"}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if got := recorder.Header().Get("Content-Type"); got != "text/event-stream" {
		t.Fatalf("content type = %q", got)
	}
	body := recorder.Body.String()
	expected := "id: 7\nevent: session.update\ndata: {\"text\":\"hello\"}\n\n"
	if body != expected {
		t.Fatalf("body = %q, want %q", body, expected)
	}
}

func TestSSEWriterRejectsLineInjection(t *testing.T) {
	recorder := httptest.NewRecorder()
	writer, _ := httpapi.NewSSEWriter(recorder)
	if err := writer.Send("event\ninjected", "1", map[string]string{}); err == nil {
		t.Fatal("expected line injection error")
	}
}
