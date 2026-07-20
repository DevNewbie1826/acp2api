package httpapi_test

import (
	"net/http/httptest"
	"strings"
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
	for _, expected := range []string{"id: 7\n", "event: session.update\n", `data: {"text":"hello"}`, "\n\n"} {
		if !strings.Contains(body, expected) {
			t.Fatalf("body %q missing %q", body, expected)
		}
	}
}

func TestSSEWriterRejectsLineInjection(t *testing.T) {
	recorder := httptest.NewRecorder()
	writer, _ := httpapi.NewSSEWriter(recorder)
	if err := writer.Send("event\ninjected", "1", map[string]string{}); err == nil {
		t.Fatal("expected line injection error")
	}
}
