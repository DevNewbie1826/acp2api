package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
)

type RequestCall struct {
	client  *Client
	id      string
	method  string
	pending <-chan response
	once    sync.Once
}

func (c *Client) Request(ctx context.Context, method string, params any, destination any) error {
	call, err := c.StartRequest(ctx, method, params)
	if err != nil {
		return err
	}
	return call.Await(ctx, destination)
}

func (c *Client) StartRequest(ctx context.Context, method string, params any) (*RequestCall, error) {
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	pending := make(chan response, 1)
	if err := c.register(id, pending); err != nil {
		return nil, err
	}
	payload, err := marshalParams(params)
	if err != nil {
		c.remove(id)
		return nil, err
	}
	if err := c.write(ctx, envelope{JSONRPC: "2.0", ID: json.RawMessage(strconv.Quote(id)), Method: method, Params: payload}); err != nil {
		c.remove(id)
		return nil, err
	}
	return &RequestCall{client: c, id: id, method: method, pending: pending}, nil
}

func (call *RequestCall) Await(ctx context.Context, destination any) error {
	defer call.remove()
	select {
	case result := <-call.pending:
		if result.err != nil {
			return result.err
		}
		if len(result.result) == 0 {
			return fmt.Errorf("%w: response missing result", ErrMalformed)
		}
		if destination == nil {
			return nil
		}
		if err := json.Unmarshal(result.result, destination); err != nil {
			return fmt.Errorf("%w: decode %s result: %v", ErrMalformed, call.method, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-call.client.done:
		return call.client.err()
	}
}

func (call *RequestCall) remove() {
	call.once.Do(func() { call.client.remove(call.id) })
}
