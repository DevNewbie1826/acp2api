package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestSendFallbackSnapshotEmitsFreshProjection locks the Finding 1 fix: after
// replay truncation the SSE fallback must re-read the session and emit the
// current projection, never the snapshot captured at stream start. Before the
// fix the handler reused the stream-start snapshot in both truncation branches,
// so a projection that advanced while the client replayed was reported stale.
func TestSendFallbackSnapshotEmitsFreshProjection(t *testing.T) {
	server, database, sessionID := newFallbackTestServer(t)

	recorder := httptest.NewRecorder()
	stream, apiError := NewSSEWriter(recorder)
	if apiError != nil {
		t.Fatalf("new SSE writer: %v", apiError)
	}
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sessionID.String()+"/events", nil)

	// Stream-start state: the projection is at revision 0.
	last := uint64(0)
	if err := server.sendFallbackSnapshot(request, stream, sessionID, &last); err != nil {
		t.Fatalf("first fallback snapshot: %v", err)
	}
	if last != 0 {
		t.Fatalf("first fallback last = %d, want 0", last)
	}

	// The projection advances after the stream-start read, as it would under
	// concurrent activity while the client is replaying truncated history.
	appendFallbackMessage(t, database, sessionID, "m1")

	// The fallback must re-read and report the fresh revision rather than the
	// stale stream-start revision captured above.
	if err := server.sendFallbackSnapshot(request, stream, sessionID, &last); err != nil {
		t.Fatalf("second fallback snapshot: %v", err)
	}
	if last != 1 {
		t.Fatalf("second fallback last = %d, want 1 (fresh), not 0 (stale)", last)
	}

	frames := splitSSEFrames(recorder.Body.String())
	if len(frames) != 2 {
		t.Fatalf("frames = %d, want 2: %q", len(frames), recorder.Body.String())
	}
	assertSnapshotRevision(t, frames[0], 0)
	assertSnapshotRevision(t, frames[1], 1)
}
