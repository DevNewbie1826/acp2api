package acp_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"acp2api/internal/acp"
)

func TestClientCancelsBlockedWrite(t *testing.T) {
	transport := newBlockingTransport()
	client := acp.NewClientWithCloser(transport, transport, transport)
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := client.Request(ctx, "ping", nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context deadline exceeded", err)
	}
}

type blockingTransport struct {
	released chan struct{}
	once     sync.Once
}

func newBlockingTransport() *blockingTransport {
	return &blockingTransport{released: make(chan struct{})}
}

func (t *blockingTransport) Read(_ []byte) (int, error) {
	<-t.released
	return 0, io.EOF
}

func (t *blockingTransport) Write(_ []byte) (int, error) {
	<-t.released
	return 0, io.ErrClosedPipe
}

func (t *blockingTransport) Close() error {
	t.once.Do(func() { close(t.released) })
	return nil
}

// Regression: StartRequest with an already-canceled context must return
// context.Canceled, emit no frame, and leave the client usable.
func TestStartRequestPrecanceledContext(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close() })

	// Counting writer detects any frame emitted to the transport.
	cw := &countingWriter{w: clientConn}
	client := acp.NewClient(clientConn, cw)
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-cancel

	_, err := client.StartRequest(ctx, "ping", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if n := cw.count(); n != 0 {
		t.Fatalf("writer called %d times, want 0 (no frame should reach peer)", n)
	}

	// Client remains usable with a live context.
	go func() {
		decoder := json.NewDecoder(serverConn)
		encoder := json.NewEncoder(serverConn)
		var request map[string]any
		if err := decoder.Decode(&request); err != nil {
			return
		}
		_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": map[string]any{}})
	}()
	liveCtx, liveCancel := context.WithTimeout(context.Background(), time.Second)
	defer liveCancel()
	if err := client.Request(liveCtx, "ping", nil, nil); err != nil {
		t.Fatalf("post-cancel request: %v", err)
	}
}

type countingWriter struct {
	mu     sync.Mutex
	writes int
	w      io.Writer
}

func (cw *countingWriter) Write(p []byte) (int, error) {
	cw.mu.Lock()
	cw.writes++
	cw.mu.Unlock()
	return cw.w.Write(p)
}

func (cw *countingWriter) count() int {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.writes
}
