package client_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"acp2api/client"
)

// recordedRequest is a single HTTP request captured by recordingServer.
type recordedRequest struct {
	Method string
	Path   string
	Query  url.Values
	Header http.Header
	Body   []byte
}

// recordingServer is an httptest server that records every request it receives
// and replies with a configurable handler (defaultRespond when nil).
type recordingServer struct {
	mu       sync.Mutex
	requests []recordedRequest
	server   *httptest.Server
	respond  func(w http.ResponseWriter, r *http.Request)
}

func newRecordingServer(t *testing.T, respond func(w http.ResponseWriter, r *http.Request)) *recordingServer {
	t.Helper()
	rs := &recordingServer{respond: respond}
	rs.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rs.mu.Lock()
		rs.requests = append(rs.requests, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.Query(),
			Header: r.Header.Clone(),
			Body:   body,
		})
		rs.mu.Unlock()
		if rs.respond != nil {
			rs.respond(w, r)
			return
		}
		defaultRespond(w, r)
	}))
	t.Cleanup(rs.server.Close)
	return rs
}

// last returns the most recently recorded request.
func (rs *recordingServer) last(t *testing.T) recordedRequest {
	t.Helper()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if len(rs.requests) == 0 {
		t.Fatal("no request recorded")
	}
	return rs.requests[len(rs.requests)-1]
}

// count returns the number of recorded requests.
func (rs *recordingServer) count() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return len(rs.requests)
}

// at returns the request at the given index.
func (rs *recordingServer) at(t *testing.T, idx int) recordedRequest {
	t.Helper()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if idx < 0 || idx >= len(rs.requests) {
		t.Fatalf("request index %d out of range [0,%d)", idx, len(rs.requests))
	}
	return rs.requests[idx]
}

// client builds a client pointed at the recording server.
func (rs *recordingServer) client(t *testing.T, opts ...client.Option) *client.Client {
	t.Helper()
	c, err := client.New(rs.server.URL, opts...)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return c
}

// defaultRespond replies 204 to deletes and session close, 200 {} to
// everything else — enough for every client decode target.
func defaultRespond(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete || strings.HasSuffix(r.URL.Path, "/close") {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{}`))
}
