package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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
	writes        chan outbound
	pendingMu     sync.Mutex
	pending       map[string]chan response
	notifications chan Notification
	handlerMu     sync.RWMutex
	handler       func(Notification)
	done          chan struct{}
	closeOnce     sync.Once
	terminalMu    sync.RWMutex
	terminalErr   error
	nextID        atomic.Uint64
}

func NewClient(reader io.Reader, writer io.Writer) *Client {
	client := &Client{
		reader:        reader,
		writer:        writer,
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
	var writeErr error
	if closer, ok := c.writer.(io.Closer); ok {
		writeErr = closer.Close()
	}
	if closer, ok := c.reader.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			return err
		}
	}
	return writeErr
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
