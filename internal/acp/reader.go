package acp

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
)

const maxACPMessageBytes = 256 << 10

func (c *Client) readLoop() {
	scanner := bufio.NewScanner(c.reader)
	scanner.Buffer(make([]byte, 4<<10), maxACPMessageBytes)
	for scanner.Scan() {
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		var message envelope
		if err := json.Unmarshal(raw, &message); err != nil {
			c.close(fmt.Errorf("%w: decode ACP message: %v", ErrMalformed, err))
			return
		}
		if message.JSONRPC != "2.0" {
			c.close(fmt.Errorf("%w: expected jsonrpc 2.0", ErrMalformed))
			return
		}
		if message.Method != "" {
			c.dispatchNotification(Notification{Method: message.Method, Params: message.Params})
			continue
		}
		c.dispatchResponse(message)
	}
	if err := scanner.Err(); err != nil {
		c.close(fmt.Errorf("%w: read ACP message: %v", ErrMalformed, err))
		return
	}
	c.close(ErrClosed)
}

func (c *Client) dispatchNotification(notification Notification) {
	c.handlerMu.RLock()
	handler := c.handler
	c.handlerMu.RUnlock()
	if handler != nil {
		handler(notification)
		return
	}
	select {
	case c.notifications <- notification:
	case <-c.done:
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
