// Package client provides a Go client for the acp2api HTTP API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

// Client is an HTTP client for the acp2api server.
//
// The underlying *http.Client has no timeout by default because some
// operations (the SSE event stream) require long-lived connections. Callers
// that want a deadline on regular requests can supply their own client via
// WithHTTPClient or set a deadline on the request context.
type Client struct {
	baseURL        string
	httpClient     *http.Client
	headers        map[string]string
	idempotencyKey func() string
}

// Option configures a Client.
type Option func(*Client)

// WithHTTPClient sets the underlying *http.Client used for requests.
func WithHTTPClient(h *http.Client) Option {
	return func(c *Client) {
		if h != nil {
			c.httpClient = h
		}
	}
}

// WithHeader adds a header sent on every request (e.g. authorization).
func WithHeader(key, value string) Option {
	return func(c *Client) { c.headers[key] = value }
}

// WithIdempotencyKeyFunc sets the function used to generate idempotency keys
// for requests that require one. The default is uuid.NewString.
func WithIdempotencyKeyFunc(f func() string) Option {
	return func(c *Client) {
		if f != nil {
			c.idempotencyKey = f
		}
	}
}

// New creates a Client for the server at baseURL. The base URL may include a
// path prefix, which is preserved when request paths are built.
func New(baseURL string, opts ...Option) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("client: parse base URL: %w", err)
	}
	if u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("client: base URL %q must include a scheme and host", baseURL)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("client: base URL %q must not include a query or fragment", baseURL)
	}
	c := &Client{
		baseURL:        strings.TrimRight(u.String(), "/"),
		httpClient:     &http.Client{},
		headers:        make(map[string]string),
		idempotencyKey: uuid.NewString,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(c)
	}
	return c, nil
}

// do executes an HTTP request and decodes the response.
//
// body is JSON-encoded when non-nil, in which case Content-Type is set to
// application/json. out receives the decoded JSON response body when non-nil;
// when nil the body is discarded (e.g. for 204 responses). Non-2xx status
// codes are decoded from the server error envelope into *APIError.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	endpoint := c.baseURL + "/" + strings.TrimPrefix(path, "/")
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}

	var reqBody io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("client: encode request body: %w", err)
		}
		reqBody = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, endpoint, reqBody)
	if err != nil {
		return fmt.Errorf("client: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range c.headers {
		req.Header.Set(key, value)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("client: do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode/100 != 2 {
		return decodeAPIError(resp)
	}

	if out == nil {
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return fmt.Errorf("client: drain response body: %w", err)
		}
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("client: decode response body: %w", err)
	}
	return nil
}

// Health checks server liveness via GET /healthz.
func (c *Client) Health(ctx context.Context) error {
	var status map[string]string
	return c.do(ctx, http.MethodGet, "/healthz", nil, nil, &status)
}
