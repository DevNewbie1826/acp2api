package acp_test

import (
	"bufio"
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

func TestClientRequestAndNotification(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close() })
	client := acp.NewClient(clientConn, clientConn)
	t.Cleanup(func() { _ = client.Close() })

	go func() {
		decoder := json.NewDecoder(serverConn)
		encoder := json.NewEncoder(serverConn)
		var request map[string]any
		_ = decoder.Decode(&request)
		_ = encoder.Encode(map[string]any{
			"jsonrpc": "2.0",
			"method":  "session/update",
			"params":  map[string]any{"sessionId": "agent-1", "update": map[string]any{}},
		})
		_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": map[string]string{"sessionId": "agent-1"}})
	}()

	var result acp.SessionNewResult
	if err := client.Request(context.Background(), "session/new", acp.SessionNewParams{CWD: "/work", MCPServers: []any{}}, &result); err != nil {
		t.Fatalf("request: %v", err)
	}
	if result.SessionID != "agent-1" {
		t.Fatalf("result = %#v", result)
	}
	select {
	case notification := <-client.Notifications():
		if notification.Method != "session/update" {
			t.Fatalf("notification = %#v", notification)
		}
	case <-time.After(time.Second):
		t.Fatal("notification not received")
	}
}

func TestClientSerializesConcurrentRequests(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close() })
	client := acp.NewClient(clientConn, clientConn)
	t.Cleanup(func() { _ = client.Close() })

	const requests = 8
	go func() {
		decoder := json.NewDecoder(bufio.NewReader(serverConn))
		encoder := json.NewEncoder(serverConn)
		for range requests {
			var request map[string]any
			if err := decoder.Decode(&request); err != nil {
				return
			}
			_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": map[string]any{}})
		}
	}()

	var group sync.WaitGroup
	for range requests {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := client.Request(context.Background(), "ping", map[string]string{}, nil); err != nil {
				t.Errorf("request: %v", err)
			}
		}()
	}
	group.Wait()
}

func TestClientRejectsMalformedResponse(t *testing.T) {
	reader, writer := io.Pipe()
	client := acp.NewClient(reader, io.Discard)
	t.Cleanup(func() { _ = client.Close() })

	go func() {
		_, _ = writer.Write([]byte("not-json\n"))
	}()
	context, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := client.Request(context, "ping", nil, nil)
	if !errors.Is(err, acp.ErrMalformed) {
		t.Fatalf("error = %v, want ErrMalformed", err)
	}
}

func TestClientCancelsBlockedWrite(t *testing.T) {
	transport := newBlockingTransport()
	client := acp.NewClient(transport, transport)
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := client.Request(ctx, "ping", nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context deadline exceeded", err)
	}
}

func TestClientReturnsClosedAfterPeerExit(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	client := acp.NewClient(clientConn, clientConn)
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
