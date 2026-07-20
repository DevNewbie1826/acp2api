package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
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

type Client struct {
	reader        io.Reader
	writer        io.Writer
	writerMu      sync.Mutex
	pendingMu     sync.Mutex
	pending       map[string]chan response
	notifications chan Notification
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
		done:          make(chan struct{}),
	}
	go client.readLoop()
	return client
}

func (c *Client) Notifications() <-chan Notification {
	return c.notifications
}

func (c *Client) Done() <-chan struct{} {
	return c.done
}

func (c *Client) Request(ctx context.Context, method string, params any, destination any) error {
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	pending := make(chan response, 1)
	if err := c.register(id, pending); err != nil {
		return err
	}
	defer c.remove(id)

	payload, err := marshalParams(params)
	if err != nil {
		return err
	}
	if err := c.write(envelope{JSONRPC: "2.0", ID: json.RawMessage(strconv.Quote(id)), Method: method, Params: payload}); err != nil {
		return err
	}
	select {
	case result := <-pending:
		if result.err != nil {
			return result.err
		}
		if destination == nil || len(result.result) == 0 || string(result.result) == "null" {
			return nil
		}
		if err := json.Unmarshal(result.result, destination); err != nil {
			return fmt.Errorf("%w: decode %s result: %v", ErrMalformed, method, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err()
	}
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
	return c.write(envelope{JSONRPC: "2.0", Method: method, Params: payload})
}

func (c *Client) Close() error {
	c.close(ErrClosed)
	if closer, ok := c.reader.(io.Closer); ok {
		return closer.Close()
	}
	return nil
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

func (c *Client) write(message envelope) error {
	c.writerMu.Lock()
	defer c.writerMu.Unlock()
	select {
	case <-c.done:
		return c.err()
	default:
	}
	if err := json.NewEncoder(c.writer).Encode(message); err != nil {
		c.close(fmt.Errorf("write ACP message: %w", err))
		return c.err()
	}
	return nil
}

func (c *Client) readLoop() {
	decoder := json.NewDecoder(c.reader)
	for {
		var message envelope
		if err := decoder.Decode(&message); err != nil {
			if errors.Is(err, io.EOF) {
				c.close(ErrClosed)
				return
			}
			c.close(fmt.Errorf("%w: decode ACP message: %v", ErrMalformed, err))
			return
		}
		if message.JSONRPC != "2.0" {
			c.close(fmt.Errorf("%w: expected jsonrpc 2.0", ErrMalformed))
			return
		}
		if message.Method != "" {
			select {
			case c.notifications <- Notification{Method: message.Method, Params: message.Params}:
			case <-c.done:
				return
			}
			continue
		}
		c.dispatchResponse(message)
	}
}

func (c *Client) dispatchResponse(message envelope) {
	if len(message.ID) == 0 {
		c.close(fmt.Errorf("%w: response missing id", ErrMalformed))
		return
	}
	var id string
	if err := json.Unmarshal(message.ID, &id); err != nil {
		c.close(fmt.Errorf("%w: response id: %v", ErrMalformed, err))
		return
	}
	c.pendingMu.Lock()
	pending := c.pending[id]
	c.pendingMu.Unlock()
	if pending == nil {
		return
	}
	if message.Error != nil {
		pending <- response{err: message.Error}
		return
	}
	pending <- response{result: message.Result}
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
