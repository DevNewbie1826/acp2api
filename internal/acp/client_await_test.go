package acp_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"

	"acp2api/internal/acp"
)

// Regression: id-only response (no result, no error) must return ErrMalformed
// even when destination is nil.
func TestAwaitMissingResultReturnsMalformed(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close() })
	client := acp.NewClientWithCloser(clientConn, clientConn, clientConn)
	t.Cleanup(func() { _ = client.Close() })

	go func() {
		decoder := json.NewDecoder(serverConn)
		encoder := json.NewEncoder(serverConn)
		var request map[string]any
		if err := decoder.Decode(&request); err != nil {
			return
		}
		// Respond with id only — no result, no error.
		_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"]})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// nil destination must still surface the malformed error.
	err := client.Request(ctx, "ping", nil, nil)
	if !errors.Is(err, acp.ErrMalformed) {
		t.Fatalf("nil destination: error = %v, want ErrMalformed", err)
	}
}

// Regression: result:null must be decoded into the destination, clearing
// initialized maps, interfaces, and pointers.
func TestAwaitNullResultClearsDestination(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close() })
	client := acp.NewClientWithCloser(clientConn, clientConn, clientConn)
	t.Cleanup(func() { _ = client.Close() })

	go func() {
		decoder := json.NewDecoder(serverConn)
		encoder := json.NewEncoder(serverConn)
		for range 3 {
			var request map[string]any
			if err := decoder.Decode(&request); err != nil {
				return
			}
			_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": nil})
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// Map destination cleared.
	m := map[string]string{"key": "value"}
	if err := client.Request(ctx, "ping", nil, &m); err != nil {
		t.Fatalf("map: %v", err)
	}
	if m != nil {
		t.Fatalf("map = %v, want nil after result:null", m)
	}

	// Interface destination cleared.
	var iface any = "initialized"
	if err := client.Request(ctx, "ping", nil, &iface); err != nil {
		t.Fatalf("interface: %v", err)
	}
	if iface != nil {
		t.Fatalf("iface = %v, want nil after result:null", iface)
	}

	// Pointer destination cleared.
	s := "initialized"
	p := &s
	if err := client.Request(ctx, "ping", nil, &p); err != nil {
		t.Fatalf("pointer: %v", err)
	}
	if p != nil {
		t.Fatalf("pointer = %v, want nil after result:null", p)
	}
}
