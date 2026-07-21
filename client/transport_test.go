package client_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"acp2api/client"
)

func TestDoDecodesErrorEnvelope(t *testing.T) {
	t.Parallel()

	rs := newRecordingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"workspace ws1 not found"}}`))
	})
	c := rs.client(t)

	_, err := c.GetWorkspace(context.Background(), "ws1")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *client.APIError", err)
	}
	if apiErr.Status != http.StatusNotFound || apiErr.Code != "not_found" || apiErr.Message != "workspace ws1 not found" {
		t.Fatalf("apiErr = %#v", apiErr)
	}
	if !client.IsCode(err, "not_found") {
		t.Fatalf("IsCode(not_found) = false for %v", err)
	}
	if client.IsCode(err, "bad_request") {
		t.Fatalf("IsCode(bad_request) = true for %v", err)
	}
}

// TestRedirectReturnsAPIError verifies that 3xx responses (when redirects are
// not followed) are surfaced as *APIError rather than treated as success.
func TestRedirectReturnsAPIError(t *testing.T) {
	t.Parallel()

	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirectSrv.Close)

	httpClient := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	c, err := client.New(redirectSrv.URL, client.WithHTTPClient(httpClient))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx := context.Background()

	cases := []struct {
		name string
		call func() error
	}{
		{"DeleteWorkspace (do)", func() error { return c.DeleteWorkspace(ctx, "ws1") }},
		{"Cancel (doIdempotent)", func() error { return c.Cancel(ctx, "s1") }},
	}
	for _, tc := range cases {
		err := tc.call()
		if err == nil {
			t.Fatalf("%s: expected error for 302 response, got nil", tc.name)
		}
		var apiErr *client.APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("%s: error type = %T, want *client.APIError", tc.name, err)
		}
		if apiErr.Status != http.StatusFound {
			t.Fatalf("%s: status = %d, want %d", tc.name, apiErr.Status, http.StatusFound)
		}
	}
}

// TestNilAPIErrorNoPanic verifies that a typed-nil *APIError does not panic on
// Error() or IsCode().
func TestNilAPIErrorNoPanic(t *testing.T) {
	t.Parallel()

	var nilErr *client.APIError
	var err error = nilErr

	// Error() must not panic.
	if got := err.Error(); got != "api error: <nil>" {
		t.Fatalf("Error() = %q, want %q", got, "api error: <nil>")
	}

	// IsCode must return false, not panic.
	if client.IsCode(err, "anything") {
		t.Fatal("IsCode(nil APIError) = true, want false")
	}
}
