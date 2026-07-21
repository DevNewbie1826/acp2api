package acp_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"acp2api/internal/acp"
)

func TestClientReturnsClosedAfterPeerExit(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	client := acp.NewClientWithCloser(clientConn, clientConn, clientConn)
	t.Cleanup(func() { _ = client.Close() })

	if err := serverConn.Close(); err != nil {
		t.Fatalf("close peer: %v", err)
	}
	select {
	case <-client.Done():
	case <-time.After(time.Second):
		t.Fatal("client did not observe peer exit")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := client.Request(ctx, "ping", nil, nil)
	if !errors.Is(err, acp.ErrClosed) {
		t.Fatalf("error = %v, want ErrClosed", err)
	}
}

// nonIdempotentCloser fails on the second Close call, proving double-close.
type nonIdempotentCloser struct {
	mu     sync.Mutex
	closed int
}

func (c *nonIdempotentCloser) Read(_ []byte) (int, error) { return 0, io.EOF }

func (c *nonIdempotentCloser) Write(p []byte) (int, error) { return len(p), nil }

func (c *nonIdempotentCloser) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed++
	if c.closed > 1 {
		return fmt.Errorf("already closed (call %d)", c.closed)
	}
	return nil
}

// Regression: Close with a shared reader/writer must call the underlying
// Close exactly once and return stable results on repeated calls.
func TestCloseSharedTransportClosesOnce(t *testing.T) {
	transport := &nonIdempotentCloser{}
	client := acp.NewClientWithCloser(transport, transport, transport)

	if err := client.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	// Repeated Close must return the same (nil) result, not re-close.
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if transport.closed != 1 {
		t.Fatalf("underlying Close called %d times, want 1", transport.closed)
	}
}

// mapTransport is a non-comparable io.ReadWriteCloser: it is a struct holding
// a map, so when boxed into an interface value `any(a) == any(b)` panics and
// it can never test identical to itself. The closes counter lives behind a
// shared pointer so value copies (reader vs writer) observe the same count.
type mapTransport struct {
	buf    map[int]byte
	closes *int
}

func newMapTransport() mapTransport {
	return mapTransport{buf: map[int]byte{}, closes: new(int)}
}

func (m mapTransport) Read(_ []byte) (int, error) { return 0, io.EOF }

func (m mapTransport) Write(p []byte) (int, error) { return len(p), nil }

func (m mapTransport) Close() error {
	*m.closes++
	if *m.closes > 1 {
		return fmt.Errorf("already closed (call %d)", *m.closes)
	}
	return nil
}

func (m mapTransport) closed() int { return *m.closes }

// Regression: a non-comparable transport supplied as both reader and writer
// must not panic sameCloser, and NewClientWithCloser must close it exactly
// once even though the two endpoints can never compare identical.
func TestCloseNonComparableSharedTransportClosesOnce(t *testing.T) {
	transport := newMapTransport()
	client := acp.NewClientWithCloser(transport, transport, transport)

	if err := client.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if n := transport.closed(); n != 1 {
		t.Fatalf("underlying Close called %d times, want 1", n)
	}
}

// Regression: sameCloser must not panic for non-comparable transports passed
// to the plain NewClient (no explicit closer). Two distinct endpoints are each
// closed once on their own path.
func TestCloseNonComparableDistinctEndpointsNoPanic(t *testing.T) {
	reader := newMapTransport()
	writer := newMapTransport()
	client := acp.NewClient(reader, writer)

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := reader.closed(); n != 1 {
		t.Fatalf("reader Close called %d times, want 1", n)
	}
	if n := writer.closed(); n != 1 {
		t.Fatalf("writer Close called %d times, want 1", n)
	}
}
