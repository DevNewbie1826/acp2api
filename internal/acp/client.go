package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
)

type envelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type response struct {
	result json.RawMessage
	err    error
}

type outbound struct {
	message envelope
	result  chan error
}

type Client struct {
	reader        io.Reader
	writer        io.Writer
	sharedCloser  io.Closer
	writes        chan outbound
	pendingMu     sync.Mutex
	pending       map[string]chan response
	notifications chan Notification
	handlerMu     sync.RWMutex
	handler       func(Notification)
	done          chan struct{}
	closeOnce     sync.Once
	transportOnce sync.Once
	transportErr  error
	terminalMu    sync.RWMutex
	terminalErr   error
	nextID        atomic.Uint64
}

// NewClient builds a client over separate reader/writer endpoints. When both
// endpoints are two faces of one duplex transport (a net.Conn, *os.File, or
// any value used for both directions), prefer NewClientWithCloser so Close
// closes the shared transport exactly once.
func NewClient(reader io.Reader, writer io.Writer) *Client {
	return NewClientWithCloser(reader, writer, nil)
}

// NewClientWithCloser builds a client whose Close closes closer exactly once.
// Pass the shared transport as closer when reader and writer back one duplex
// connection; pass nil for independent endpoints, in which case each endpoint
// that implements io.Closer is closed separately.
func NewClientWithCloser(reader io.Reader, writer io.Writer, closer io.Closer) *Client {
	client := &Client{
		reader:        reader,
		writer:        writer,
		sharedCloser:  closer,
		pending:       make(map[string]chan response),
		notifications: make(chan Notification, 128),
		writes:        make(chan outbound, 64),
		done:          make(chan struct{}),
	}
	go client.writeLoop()
	go client.readLoop()
	return client
}

func (c *Client) Notifications() <-chan Notification {
	return c.notifications
}

func (c *Client) SetNotificationHandler(handler func(Notification)) {
	c.handlerMu.Lock()
	c.handler = handler
	c.handlerMu.Unlock()
}

func (c *Client) Done() <-chan struct{} {
	return c.done
}

func (c *Client) Notify(ctx context.Context, method string, params any) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err()
	default:
	}
	payload, err := marshalParams(params)
	if err != nil {
		return err
	}
	return c.write(ctx, envelope{JSONRPC: "2.0", Method: method, Params: payload})
}

func (c *Client) Close() error {
	c.close(ErrClosed)
	c.transportOnce.Do(func() {
		if c.sharedCloser != nil {
			c.transportErr = c.sharedCloser.Close()
			return
		}
		var writeErr error
		if closer, ok := c.writer.(io.Closer); ok {
			writeErr = closer.Close()
		}
		if closer, ok := c.reader.(io.Closer); ok && !sameCloser(c.reader, c.writer) {
			if err := closer.Close(); err != nil {
				c.transportErr = err
				return
			}
		}
		c.transportErr = writeErr
	})
	return c.transportErr
}

// sameCloser reports whether reader and writer are the identical value, so a
// shared transport (one *os.File or net.Conn used for both directions) is
// closed exactly once. Non-comparable concrete types (structs holding slices
// or maps) can never test identical, so they report false without panicking.
func sameCloser(reader io.Reader, writer io.Writer) bool {
	if !reflect.ValueOf(reader).Comparable() {
		return false
	}
	return any(reader) == any(writer)
}

func (c *Client) register(id string, pending chan response) error {
	select {
	case <-c.done:
		return c.err()
	default:
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	select {
	case <-c.done:
		return c.err()
	default:
		c.pending[id] = pending
		return nil
	}
}

func (c *Client) remove(id string) {
	c.pendingMu.Lock()
	delete(c.pending, id)
	c.pendingMu.Unlock()
}

func (c *Client) write(ctx context.Context, message envelope) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err()
	default:
	}
	outbound := outbound{message: message, result: make(chan error, 1)}
	select {
	case c.writes <- outbound:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err()
	}
	select {
	case err := <-outbound.result:
		return err
	case <-ctx.Done():
		_ = c.Close()
		return ctx.Err()
	case <-c.done:
		return c.err()
	}
}

func (c *Client) writeLoop() {
	encoder := json.NewEncoder(c.writer)
	for {
		select {
		case <-c.done:
			return
		case outbound := <-c.writes:
			err := encoder.Encode(outbound.message)
			if err != nil {
				c.close(fmt.Errorf("write ACP message: %w", err))
			}
			select {
			case outbound.result <- err:
			case <-c.done:
			}
			if err != nil {
				return
			}
		}
	}
}

func (c *Client) close(err error) {
	c.closeOnce.Do(func() {
		c.terminalMu.Lock()
		c.terminalErr = err
		c.terminalMu.Unlock()
		close(c.done)
	})
}

func (c *Client) err() error {
	c.terminalMu.RLock()
	defer c.terminalMu.RUnlock()
	if c.terminalErr == nil {
		return ErrClosed
	}
	return c.terminalErr
}

func marshalParams(params any) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("%w: encode params: %v", ErrMalformed, err)
	}
	return encoded, nil
}
