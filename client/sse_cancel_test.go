package client_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"acp2api/client"
)

// fakeRoundTripper returns a canned response for testing SSE without a server.
// bodyClosed records whether the response body was closed.
type fakeRoundTripper struct {
	body       string
	bodyClosed atomic.Bool
}

func (f *fakeRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body: &trackingReadCloser{
			Reader: strings.NewReader(f.body),
			closed: &f.bodyClosed,
		},
	}, nil
}

// trackingReadCloser records Close calls via an atomic flag.
type trackingReadCloser struct {
	*strings.Reader
	closed *atomic.Bool
}

func (t *trackingReadCloser) Close() error {
	t.closed.Store(true)
	return nil
}

// TestNextCanceledContextReturnsContextError verifies that calling Next with an
// already-canceled context returns the context error even when buffered data
// is available, closes the body, and leaves the stream terminally broken so
// later Next calls never surface the buffered second frame.
func TestNextCanceledContextReturnsContextError(t *testing.T) {
	t.Parallel()

	// Two complete SSE events in one body read.
	body := "id: 1\nevent: snapshot\ndata: {}\n\nid: 2\nevent: session.update\ndata: {}\n\n"
	rt := &fakeRoundTripper{body: body}
	httpClient := &http.Client{Transport: rt}
	c, err := client.New("http://fake.invalid", client.WithHTTPClient(httpClient))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	stream, err := c.Events(context.Background(), "s1", 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}

	// Consume the first event successfully.
	if _, err := stream.Next(context.Background()); err != nil {
		t.Fatalf("first next: %v", err)
	}

	// Cancel a distinct per-call context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = stream.Next(ctx)
	if err == nil {
		t.Fatal("expected error from canceled context, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if !rt.bodyClosed.Load() {
		t.Fatal("expected stream body to be closed after canceled Next")
	}

	// The stream must now be terminally broken: a fresh, live context must
	// still get the terminal error rather than the buffered second frame or a
	// clean io.EOF.
	ev, err := stream.Next(context.Background())
	if err == nil {
		t.Fatalf("next after cancel returned event %+v, want terminal error", ev)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("next after cancel = %v, want context.Canceled", err)
	}
}

// blockingReadCloser serves its initial bytes, then blocks Read until Close is
// called (returning io.EOF), so a test can hold Next inside the buffered read
// while a context cancel fires and closes the body. blocked is closed the
// instant Read begins waiting on done, letting a test synchronize on the
// goroutine actually reaching the blocking read before canceling.
type blockingReadCloser struct {
	first     *strings.Reader
	done      chan struct{}
	blocked   chan struct{}
	once      sync.Once
	blockOnce sync.Once
	closed    *atomic.Bool
}

func (b *blockingReadCloser) Read(p []byte) (int, error) {
	if b.first.Len() > 0 {
		return b.first.Read(p)
	}
	b.blockOnce.Do(func() { close(b.blocked) })
	<-b.done
	return 0, io.EOF
}

func (b *blockingReadCloser) Close() error {
	b.closed.Store(true)
	b.once.Do(func() { close(b.done) })
	return nil
}

// blockingRoundTripper returns a body that serves one frame then blocks until
// the body is closed. bodyClosed records whether Close was called.
type blockingRoundTripper struct {
	body       string
	blocked    chan struct{}
	bodyClosed atomic.Bool
}

func (b *blockingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body: &blockingReadCloser{
			first:   strings.NewReader(b.body),
			done:    make(chan struct{}),
			blocked: b.blocked,
			closed:  &b.bodyClosed,
		},
	}, nil
}

// TestNextMidStreamCancelTerminatesStream verifies that canceling a context
// while Next is blocked reading the body terminates the stream: the pending
// call reports the context error and every subsequent Next (even with a fresh
// context) keeps returning it instead of any buffered frame.
func TestNextMidStreamCancelTerminatesStream(t *testing.T) {
	t.Parallel()

	// One complete frame, then the body blocks until it is closed.
	rt := &blockingRoundTripper{body: "id: 1\nevent: snapshot\ndata: {}\n\n", blocked: make(chan struct{})}
	httpClient := &http.Client{Transport: rt}
	c, err := client.New("http://fake.invalid", client.WithHTTPClient(httpClient))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	stream, err := c.Events(context.Background(), "s1", 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}

	// Consume the first event successfully.
	if _, err := stream.Next(context.Background()); err != nil {
		t.Fatalf("first next: %v", err)
	}

	// Start a Next that blocks reading the (empty) body. Wait until the body
	// signals it reached the blocking read so the cancel below exercises the
	// interrupted-blocked-read path rather than Next's already-canceled fast
	// path. Canceling the context closes the body, unblocking the read; Next
	// then reports the context error.
	ctx, cancel := context.WithCancel(context.Background())
	nextErr := make(chan error, 1)
	go func() {
		_, err := stream.Next(ctx)
		nextErr <- err
	}()

	select {
	case <-rt.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Next to block reading the body")
	}
	cancel()

	select {
	case err := <-nextErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-stream canceled next = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		_ = stream.Close()
		t.Fatal("timed out waiting for canceled Next to return")
	}
	if !rt.bodyClosed.Load() {
		t.Fatal("expected stream body to be closed after mid-stream cancel")
	}

	// Terminal: a fresh context must keep returning the terminal error.
	ev, err := stream.Next(context.Background())
	if err == nil {
		t.Fatalf("next after mid-stream cancel returned event %+v, want terminal error", ev)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("next after mid-stream cancel = %v, want context.Canceled", err)
	}
}
