package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"acp2api/internal/httpapi"
)

func TestDecodeJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		contentType string
		body        string
		wantCode    string
	}{
		{name: "valid", contentType: "application/json", body: `{"name":"bridge"}`},
		{name: "wrong content type", contentType: "text/plain", body: `{"name":"bridge"}`, wantCode: "content_type_required"},
		{name: "unknown field", contentType: "application/json", body: `{"name":"bridge","extra":true}`, wantCode: "bad_request"},
		{name: "trailing object", contentType: "application/json", body: `{"name":"bridge"} {"name":"again"}`, wantCode: "bad_request"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(test.body))
			request.Header.Set("Content-Type", test.contentType)
			var payload struct {
				Name string `json:"name"`
			}
			apiError := httpapi.DecodeJSON(request, &payload)
			if test.wantCode == "" {
				if apiError != nil || payload.Name != "bridge" {
					t.Fatalf("error = %v, payload = %#v", apiError, payload)
				}
				return
			}
			if apiError == nil || apiError.Code != test.wantCode {
				t.Fatalf("error = %#v, want code %q", apiError, test.wantCode)
			}
		})
	}
}

func TestIdempotencyKey(t *testing.T) {
	t.Parallel()

	request := httptest.NewRequest(http.MethodPost, "/", nil)
	if _, apiError := httpapi.IdempotencyKey(request); apiError == nil || apiError.Status != http.StatusPreconditionRequired {
		t.Fatalf("missing key error = %#v", apiError)
	}
	request.Header.Set("Idempotency-Key", "request-1")
	key, apiError := httpapi.IdempotencyKey(request)
	if apiError != nil || key != "request-1" {
		t.Fatalf("key/error = %q/%v", key, apiError)
	}
	request.Header.Set("Idempotency-Key", strings.Repeat("a", 257))
	if _, apiError := httpapi.IdempotencyKey(request); apiError == nil || apiError.Code != "bad_request" {
		t.Fatalf("oversize key error = %#v", apiError)
	}
}
