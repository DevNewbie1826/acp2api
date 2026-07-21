package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// startGatedHandler launches the sessionEvents handler in a goroutine with a
// bounded lifecycle: cleanup cancels the request, releases the flush gate
// through a sync.Once, and waits for the goroutine with a deadline so a
// t.Fatalf anywhere in the test cannot leak the handler.
func startGatedHandler(
	t *testing.T,
	server *Server,
	writer *flushGateWriter,
	request *http.Request,
	cancel context.CancelFunc,
	gate chan struct{},
	reached chan struct{},
) (done chan struct{}, release func()) {
	t.Helper()
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }

	done = make(chan struct{})
	t.Cleanup(func() {
		cancel()
		release()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("handler goroutine did not exit after cleanup")
		}
	})

	go func() {
		defer close(done)
		server.sessionEvents(writer, request)
	}()

	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for handler to reach flush gate")
	}
	return done, release
}

// stopHandler cancels the request, releases the gate, and waits for the
// handler goroutine to finish with a bounded deadline.
func stopHandler(t *testing.T, cancel context.CancelFunc, release func(), done chan struct{}) {
	t.Helper()
	cancel()
	release()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for handler to exit")
	}
}

// TestSessionEventsFallbackCursorReplayTruncation covers the FIRST fallback
// block in sessionEvents: the cursor-supplied branch where the initial
// writeReplay itself returns truncated. The gate blocks NewSSEWriter's header
// flush (gateAt: 1) so no replay has started yet; events are appended and
// compacted while blocked, creating a gap that the first EventsAfter call
// detects. The resulting fallback snapshot must carry the post-compaction
// revision, which a stale stream-start snapshot could never satisfy.
//
// A replay hook blocks the SECOND EventsAfter call (the unconditional
// writeReplay after the cursor branch). At that synchronization point the
// test asserts the revision-4 fallback frame already exists, locking the
// cursor-branch fallback: if it were removed, no snapshot would be present
// when the second replay is entered and the assertion would fail.
func TestSessionEventsFallbackCursorReplayTruncation(t *testing.T) {
	server, database, sessionID := newFallbackTestServer(t)
	ctx := context.Background()

	// Seed one event so the stream-start snapshot is at revision 1 and the
	// cursor branch is taken (after=0 < revision 1).
	appendFallbackMessage(t, database, sessionID, "m0")

	// Gate the SSE header flush (flush #1 in NewSSEWriter) so the handler
	// blocks before any replay begins.
	gate := make(chan struct{})
	reached := make(chan struct{})
	writer := &flushGateWriter{syncBuffer: newSyncBuffer(), gateAt: 1, gate: gate, reached: reached}
	requestCtx, cancel := context.WithCancel(ctx)
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sessionID.String()+"/events?after=0", nil).WithContext(requestCtx)
	request.SetPathValue("sessionID", sessionID.String())

	// Install a replay hook that blocks the SECOND EventsAfter call — the
	// unconditional writeReplay that follows the cursor branch. The first
	// call (cursor-branch replay) passes through unblocked.
	var replayCount atomic.Int32
	replayGate := make(chan struct{})
	replayReached := make(chan struct{})
	var reachedOnce, gateOnce sync.Once
	releaseReplay := func() { gateOnce.Do(func() { close(replayGate) }) }
	database.SetTestReplayHook(func() {
		if replayCount.Add(1) == 2 {
			reachedOnce.Do(func() { close(replayReached) })
			<-replayGate
		}
	})
	t.Cleanup(func() {
		database.SetTestReplayHook(nil)
		releaseReplay()
	})

	done, release := startGatedHandler(t, server, writer, request, cancel, gate, reached)

	// While the handler is blocked at the header flush, append events and
	// compact so the first cursor replay sees a gap.
	for i := range 3 {
		appendFallbackMessage(t, database, sessionID, "m"+strconv.Itoa(i+1))
	}
	if _, err := database.CompactEvents(ctx, 1); err != nil {
		t.Fatalf("compact: %v", err)
	}
	// Release; the first writeReplay now returns truncated, triggering
	// sendFallbackSnapshot at the post-compaction revision (4).
	release()

	// Wait for the handler to reach the second EventsAfter call. At this
	// point the cursor-branch fallback must have already written the
	// revision-4 snapshot into the buffer.
	select {
	case <-replayReached:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second replay call")
	}

	// Assert the cursor-branch fallback frame exists BEFORE the second
	// writeReplay proceeds. This is the synchronization point that locks
	// the cursor-branch fallback: if it were removed, last would remain 0,
	// no snapshot would be in the buffer, and this assertion would fail.
	waitForFrames(t, writer.syncBuffer, 1)
	frames := splitSSEFrames(writer.body())
	if len(frames) < 1 {
		t.Fatalf("frames = %d, want >= 1 before second replay: %q", len(frames), writer.body())
	}
	assertSnapshotRevision(t, frames[0], 4)

	// Release the second replay and verify the handler completes cleanly.
	releaseReplay()
	stopHandler(t, cancel, release, done)
}

// TestSessionEventsFallbackCursorReplay exercises the real sessionEvents handler
// through the cursor-supplied branch under the blocked-replay race: a replayable
// event is seeded, the first replay flush is gated, and while it is blocked more
// events are appended and compacted. After release, the live replay returns
// truncated and sendFallbackSnapshot must emit a fresh snapshot at the
// post-compaction revision — strictly greater than the stream-start snapshot and
// the replayed event, which a stale stream-start snapshot could never satisfy.
func TestSessionEventsFallbackCursorReplay(t *testing.T) {
	server, database, sessionID := newFallbackTestServer(t)
	ctx := context.Background()

	// Seed one replayable event so the stream-start snapshot is at revision 1
	// and the cursor branch has an event to replay.
	appendFallbackMessage(t, database, sessionID, "m0")

	// Gate the first replay flush (flush #2: #1 is the SSE header flush in
	// NewSSEWriter) so state can advance while the handler is mid-replay.
	gate := make(chan struct{})
	reached := make(chan struct{})
	writer := &flushGateWriter{syncBuffer: newSyncBuffer(), gateAt: 2, gate: gate, reached: reached}
	requestCtx, cancel := context.WithCancel(ctx)
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sessionID.String()+"/events?after=0", nil).WithContext(requestCtx)
	request.SetPathValue("sessionID", sessionID.String())

	done, release := startGatedHandler(t, server, writer, request, cancel, gate, reached)

	// While blocked, append more events and compact to create a replay gap
	// after the stream-start snapshot was taken.
	for i := range 3 {
		appendFallbackMessage(t, database, sessionID, "m"+strconv.Itoa(i+1))
	}
	if _, err := database.CompactEvents(ctx, 1); err != nil {
		t.Fatalf("compact: %v", err)
	}
	// Release the replay; the live writeReplay now sees a gap and returns
	// truncated, triggering sendFallbackSnapshot at the fresh revision (4).
	release()

	waitForFrames(t, writer.syncBuffer, 2)
	stopHandler(t, cancel, release, done)

	frames := splitSSEFrames(writer.body())
	if len(frames) < 2 {
		t.Fatalf("frames = %d, want >= 2: %q", len(frames), writer.body())
	}
	// First frame: the replayed event at revision 1.
	if want := "id: 1"; !strings.HasPrefix(frames[0], want) {
		t.Fatalf("first frame = %q, want prefix %q", frames[0], want)
	}
	// Second frame: the fallback snapshot at the post-compaction revision (4),
	// strictly greater than the stream-start snapshot/replay revision (1).
	assertSnapshotRevision(t, frames[1], 4)
}

// TestSessionEventsFallbackNoCursor exercises the real sessionEvents handler
// through the no-cursor branch: after the stream-start snapshot is flushed,
// events are appended and compacted so the subsequent writeReplay returns
// truncated, forcing sendFallbackSnapshot to emit the fresh revision.
func TestSessionEventsFallbackNoCursor(t *testing.T) {
	server, database, sessionID := newFallbackTestServer(t)
	ctx := context.Background()

	gate := make(chan struct{})
	reached := make(chan struct{})
	writer := &flushGateWriter{syncBuffer: newSyncBuffer(), gateAt: 2, gate: gate, reached: reached}
	requestCtx, cancel := context.WithCancel(ctx)
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sessionID.String()+"/events", nil).WithContext(requestCtx)
	request.SetPathValue("sessionID", sessionID.String())

	done, release := startGatedHandler(t, server, writer, request, cancel, gate, reached)

	// While blocked, append events and compact to create a replay gap.
	for i := range 5 {
		appendFallbackMessage(t, database, sessionID, "m"+strconv.Itoa(i))
	}
	if _, err := database.CompactEvents(ctx, 1); err != nil {
		t.Fatalf("compact: %v", err)
	}

	// Release the handler; writeReplay(last=0) now sees a gap and returns
	// truncated, triggering sendFallbackSnapshot at the fresh revision.
	release()

	waitForFrames(t, writer.syncBuffer, 2)
	stopHandler(t, cancel, release, done)

	frames := splitSSEFrames(writer.body())
	if len(frames) < 2 {
		t.Fatalf("frames = %d, want >= 2: %q", len(frames), writer.body())
	}
	// First frame: stream-start snapshot at revision 0.
	assertSnapshotRevision(t, frames[0], 0)
	// Second frame: fallback snapshot at the current revision (5).
	assertSnapshotRevision(t, frames[1], 5)
}
