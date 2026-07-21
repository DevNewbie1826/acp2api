package httpapi

import (
	"net/http"
	"strings"
	"sync"
)

// syncBuffer is a thread-safe SSE response writer for concurrent handler tests.
type syncBuffer struct {
	mu   sync.Mutex
	buf  strings.Builder
	hdr  http.Header
	code int
}

func newSyncBuffer() *syncBuffer {
	return &syncBuffer{hdr: make(http.Header), code: http.StatusOK}
}

func (w *syncBuffer) Header() http.Header { return w.hdr }

func (w *syncBuffer) WriteHeader(code int) {
	w.mu.Lock()
	w.code = code
	w.mu.Unlock()
}

func (w *syncBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *syncBuffer) Flush() {}

func (w *syncBuffer) body() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// flushGateWriter blocks the Nth flush until the gate channel is closed,
// letting tests synchronize concurrent state changes with the SSE handler.
// It closes reached when the gate flush is entered, so callers can wait for
// the handler to arrive at the synchronization point before mutating state.
type flushGateWriter struct {
	*syncBuffer
	mu      sync.Mutex
	count   int
	gateAt  int
	gate    chan struct{}
	reached chan struct{}
}

func (w *flushGateWriter) Flush() {
	w.mu.Lock()
	w.count++
	shouldBlock := w.count == w.gateAt
	w.mu.Unlock()
	if shouldBlock {
		close(w.reached)
		<-w.gate
	}
}
