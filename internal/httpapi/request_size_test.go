package httpapi_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"acp2api/internal/bridge"
	"acp2api/internal/clock"
	"acp2api/internal/httpapi"
	"acp2api/internal/store"
)

// TestOversizedBodyReturnsRequestTooLarge drives the real middleware + handler
// with a body exceeding the 1 MiB limit and asserts the response is classified
// as 413 request_too_large rather than a generic 400. A recorder is used to
// avoid the early-response/connection-close flakiness of a raw network round
// trip.
func TestOversizedBodyReturnsRequestTooLarge(t *testing.T) {
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	manager := bridge.NewManager(database, clock.FixedClock{Time: now}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)
	handler := httpapi.NewServer(manager, nil).Handler()

	// A known field with an overlong value pushes the body past the limit while
	// the decoder is still reading it, so the byte limit (not unknown-field
	// rejection) is what fires.
	body := `{"rootPath":"` + strings.Repeat("a", (1<<20)+16) + `"}`
	request := httptest.NewRequest(http.MethodPost, "/v1/workspaces", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if envelope.Error.Code != "request_too_large" {
		t.Fatalf("code = %q, want request_too_large", envelope.Error.Code)
	}
}

// TestTrailingDataReturnsRequestTooLarge drives the real middleware + handler
// with a complete valid JSON object followed by more than the 1 MiB limit of
// trailing whitespace. The first decode succeeds; the second decode (trailing
// data check) hits *http.MaxBytesError and must produce 413, not 400.
func TestTrailingDataReturnsRequestTooLarge(t *testing.T) {
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(context.Background(), ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	manager := bridge.NewManager(database, clock.FixedClock{Time: now}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(manager.Close)
	handler := httpapi.NewServer(manager, nil).Handler()

	body := `{"rootPath":"/tmp"}` + strings.Repeat(" ", (1<<20)+16)
	request := httptest.NewRequest(http.MethodPost, "/v1/workspaces", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if envelope.Error.Code != "request_too_large" {
		t.Fatalf("code = %q, want request_too_large", envelope.Error.Code)
	}
}
