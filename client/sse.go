package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// StreamEvent is a single event delivered over the session SSE stream.
type StreamEvent struct {
	// Name is the SSE event name: "snapshot" or "session.update".
	Name string
	// Revision is parsed from the SSE id line; 0 if the event carried no id.
	Revision uint64
	// Snapshot is non-nil when Name == "snapshot".
	Snapshot *Session
	// Update is non-nil when Name == "session.update".
	Update *Event
}

// EventStream is an open SSE connection to a session's event endpoint. Callers
// must call Close when done to release the underlying connection.
type EventStream struct {
	resp   *http.Response
	reader *bufio.Reader
}

// Events opens the SSE event stream for a session.
//
// after=0 means no resume cursor: the server sends a "snapshot" event first,
// followed by live "session.update" events. after>0 resumes from that revision
// via the ?after=N query parameter.
//
// The request is bound to ctx; canceling ctx closes the response body, which
// unblocks any in-progress Next call. Non-2xx responses are decoded into
// *APIError.
func (c *Client) Events(ctx context.Context, sessionID string, after uint64) (*EventStream, error) {
	if err := requireID("sessionID", sessionID); err != nil {
		return nil, err
	}
	endpoint := c.baseURL + "/v1/sessions/" + url.PathEscape(sessionID) + "/events"
	if after > 0 {
		query := url.Values{"after": {strconv.FormatUint(after, 10)}}
		endpoint += "?" + query.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	for key, value := range c.headers {
		req.Header.Set(key, value)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("client: do request: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		defer resp.Body.Close()
		return nil, decodeAPIError(resp)
	}

	// bufio.Reader has no token limit: the server serializes a whole session
	// snapshot as a single data line with no size cap.
	return &EventStream{resp: resp, reader: bufio.NewReader(resp.Body)}, nil
}

// Next returns the next event from the stream. It returns io.EOF when the
// stream ends cleanly (server closed the connection).
//
// Canceling ctx closes the underlying connection, which unblocks the pending
// read and permanently terminates the stream; the context error is reported.
// The context passed to Events governs the whole stream's lifetime the same
// way.
func (s *EventStream) Next(ctx context.Context) (StreamEvent, error) {
	stop := context.AfterFunc(ctx, func() { _ = s.resp.Body.Close() })
	defer stop()

	var (
		id   uint64
		name string
		data string
		seen bool
	)
	for {
		line, err := s.reader.ReadString('\n')
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return StreamEvent{}, fmt.Errorf("client: event stream: %w", ctxErr)
			}
			if errors.Is(err, io.EOF) {
				if line == "" {
					return StreamEvent{}, io.EOF
				}
				// Partial final line: process it below; the next read
				// returns io.EOF.
			} else {
				return StreamEvent{}, fmt.Errorf("client: read event stream: %w", err)
			}
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			// Blank line terminates an event; ignore stray blank lines.
			if !seen {
				continue
			}
			ev := StreamEvent{Name: name, Revision: id}
			switch name {
			case "snapshot":
				var sess Session
				if err := json.Unmarshal([]byte(data), &sess); err != nil {
					return StreamEvent{}, fmt.Errorf("client: decode snapshot event: %w", err)
				}
				ev.Snapshot = &sess
			case "session.update":
				var upd Event
				if err := json.Unmarshal([]byte(data), &upd); err != nil {
					return StreamEvent{}, fmt.Errorf("client: decode session.update event: %w", err)
				}
				ev.Update = &upd
			}
			return ev, nil
		}
		field, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "id":
			seen = true
			if n, err := strconv.ParseUint(value, 10, 64); err == nil {
				id = n
			}
		case "event":
			seen = true
			name = value
		case "data":
			seen = true
			data = value
		}
	}
}

// Close closes the stream and releases the underlying connection.
func (s *EventStream) Close() error {
	return s.resp.Body.Close()
}
