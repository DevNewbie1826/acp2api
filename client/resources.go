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
)

// doIdempotent executes an HTTP request carrying the given Idempotency-Key
// header. It otherwise behaves exactly like do: body is JSON-encoded when
// non-nil (setting Content-Type), out receives the decoded JSON response when
// non-nil (nil discards the body, e.g. for 204 responses). Non-2xx status
// codes are decoded into *APIError.
//
// do's pinned signature cannot attach per-request headers, so the idempotent
// endpoints (prompt, cancel, close, delete session) route through this helper.
func (c *Client) doIdempotent(ctx context.Context, method, path string, body any, out any, key string) error {
	endpoint := c.baseURL + "/" + strings.TrimPrefix(path, "/")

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
	req.Header.Set("Idempotency-Key", key)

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

// requireID rejects an empty resource ID before a request path is built; an
// empty ID would otherwise produce a collection route whose response decodes
// into a misleading zero value.
func requireID(name, id string) error {
	if id == "" {
		return fmt.Errorf("client: %s must not be empty", name)
	}
	return nil
}

// CreateWorkspace registers a new workspace rooted at rootPath via
// POST /v1/workspaces.
func (c *Client) CreateWorkspace(ctx context.Context, rootPath string) (Workspace, error) {
	var ws Workspace
	body := struct {
		RootPath string `json:"rootPath"`
	}{RootPath: rootPath}
	err := c.do(ctx, http.MethodPost, "/v1/workspaces", nil, body, &ws)
	return ws, err
}

// ListWorkspaces returns all workspaces via GET /v1/workspaces.
func (c *Client) ListWorkspaces(ctx context.Context) ([]Workspace, error) {
	var envelope struct {
		Workspaces []Workspace `json:"workspaces"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/workspaces", nil, nil, &envelope)
	return envelope.Workspaces, err
}

// GetWorkspace fetches a single workspace by ID via
// GET /v1/workspaces/{workspaceID}.
func (c *Client) GetWorkspace(ctx context.Context, id string) (Workspace, error) {
	if err := requireID("workspaceID", id); err != nil {
		return Workspace{}, err
	}
	var ws Workspace
	err := c.do(ctx, http.MethodGet, "/v1/workspaces/"+url.PathEscape(id), nil, nil, &ws)
	return ws, err
}

// DeleteWorkspace removes a workspace by ID via
// DELETE /v1/workspaces/{workspaceID}. The server responds with 204 and no
// body.
func (c *Client) DeleteWorkspace(ctx context.Context, id string) error {
	if err := requireID("workspaceID", id); err != nil {
		return err
	}
	return c.do(ctx, http.MethodDelete, "/v1/workspaces/"+url.PathEscape(id), nil, nil, nil)
}

// CreateRuntime starts a new runtime running command with args via
// POST /v1/runtimes.
func (c *Client) CreateRuntime(ctx context.Context, command string, args []string) (Runtime, error) {
	var rt Runtime
	body := struct {
		Command string   `json:"command"`
		Args    []string `json:"args"`
	}{Command: command, Args: args}
	err := c.do(ctx, http.MethodPost, "/v1/runtimes", nil, body, &rt)
	return rt, err
}

// ListRuntimes returns all runtimes via GET /v1/runtimes.
func (c *Client) ListRuntimes(ctx context.Context) ([]Runtime, error) {
	var envelope struct {
		Runtimes []Runtime `json:"runtimes"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/runtimes", nil, nil, &envelope)
	return envelope.Runtimes, err
}

// GetRuntime fetches a single runtime by ID via GET /v1/runtimes/{runtimeID}.
func (c *Client) GetRuntime(ctx context.Context, id string) (Runtime, error) {
	if err := requireID("runtimeID", id); err != nil {
		return Runtime{}, err
	}
	var rt Runtime
	err := c.do(ctx, http.MethodGet, "/v1/runtimes/"+url.PathEscape(id), nil, nil, &rt)
	return rt, err
}

// RestartRuntime restarts a runtime by ID via
// POST /v1/runtimes/{runtimeID}/restart. The request carries no body; the
// server responds with the updated runtime.
func (c *Client) RestartRuntime(ctx context.Context, id string) (Runtime, error) {
	if err := requireID("runtimeID", id); err != nil {
		return Runtime{}, err
	}
	var rt Runtime
	err := c.do(ctx, http.MethodPost, "/v1/runtimes/"+url.PathEscape(id)+"/restart", nil, nil, &rt)
	return rt, err
}

// DeleteRuntime stops and removes a runtime by ID via
// DELETE /v1/runtimes/{runtimeID}. The server responds with 204 and no body.
func (c *Client) DeleteRuntime(ctx context.Context, id string) error {
	if err := requireID("runtimeID", id); err != nil {
		return err
	}
	return c.do(ctx, http.MethodDelete, "/v1/runtimes/"+url.PathEscape(id), nil, nil, nil)
}

// CreateSession opens a new session on the given runtime and workspace via
// POST /v1/sessions.
func (c *Client) CreateSession(ctx context.Context, runtimeID, workspaceID string) (Session, error) {
	if err := requireID("runtimeID", runtimeID); err != nil {
		return Session{}, err
	}
	if err := requireID("workspaceID", workspaceID); err != nil {
		return Session{}, err
	}
	var s Session
	body := struct {
		RuntimeID   string `json:"runtimeId"`
		WorkspaceID string `json:"workspaceId"`
	}{RuntimeID: runtimeID, WorkspaceID: workspaceID}
	err := c.do(ctx, http.MethodPost, "/v1/sessions", nil, body, &s)
	return s, err
}

// ListSessions returns sessions, optionally narrowed by filter, via
// GET /v1/sessions. Non-empty filter fields are sent as workspaceId and
// runtimeId query parameters.
func (c *Client) ListSessions(ctx context.Context, filter SessionFilter) ([]Session, error) {
	var query url.Values
	if filter.WorkspaceID != "" || filter.RuntimeID != "" {
		query = url.Values{}
		if filter.WorkspaceID != "" {
			query.Set("workspaceId", filter.WorkspaceID)
		}
		if filter.RuntimeID != "" {
			query.Set("runtimeId", filter.RuntimeID)
		}
	}
	var envelope struct {
		Sessions []Session `json:"sessions"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/sessions", query, nil, &envelope)
	return envelope.Sessions, err
}

// GetSession fetches a single session by ID via GET /v1/sessions/{sessionID}.
func (c *Client) GetSession(ctx context.Context, id string) (Session, error) {
	if err := requireID("sessionID", id); err != nil {
		return Session{}, err
	}
	var s Session
	err := c.do(ctx, http.MethodGet, "/v1/sessions/"+url.PathEscape(id), nil, nil, &s)
	return s, err
}

// Prompt submits a prompt to a session via
// POST /v1/sessions/{sessionID}/prompts, generating a fresh Idempotency-Key
// for the call. Because the generated key is not exposed, an application that
// must retry a prompt after a lost response without risking a duplicate
// command should use PromptWithKey with a stable key instead.
func (c *Client) Prompt(ctx context.Context, sessionID, text string) (PromptResult, error) {
	if err := requireID("sessionID", sessionID); err != nil {
		return PromptResult{}, err
	}
	return c.PromptWithKey(ctx, sessionID, text, c.idempotencyKey())
}

// PromptWithKey behaves like Prompt but sends the caller-supplied
// Idempotency-Key. Retrying with the same key after a lost or ambiguous
// response lets the server deduplicate the command instead of running the
// prompt twice.
func (c *Client) PromptWithKey(ctx context.Context, sessionID, text, key string) (PromptResult, error) {
	if err := requireID("sessionID", sessionID); err != nil {
		return PromptResult{}, err
	}
	var result PromptResult
	body := struct {
		Text string `json:"text"`
	}{Text: text}
	err := c.doIdempotent(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/prompts", body, &result, key)
	return result, err
}

// Cancel requests cancellation of the session's active turn via
// POST /v1/sessions/{sessionID}/cancel. The request carries no body; a fresh
// Idempotency-Key header is generated for each call.
func (c *Client) Cancel(ctx context.Context, sessionID string) error {
	if err := requireID("sessionID", sessionID); err != nil {
		return err
	}
	return c.doIdempotent(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/cancel", nil, nil, c.idempotencyKey())
}

// CloseSession closes a session via POST /v1/sessions/{sessionID}/close. The
// request carries no body and the server responds with 204; a fresh
// Idempotency-Key header is generated for each call.
func (c *Client) CloseSession(ctx context.Context, sessionID string) error {
	if err := requireID("sessionID", sessionID); err != nil {
		return err
	}
	return c.doIdempotent(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/close", nil, nil, c.idempotencyKey())
}

// DeleteSession permanently deletes a session via
// DELETE /v1/sessions/{sessionID}. The server responds with 204 and no body;
// a fresh Idempotency-Key header is generated for each call.
func (c *Client) DeleteSession(ctx context.Context, sessionID string) error {
	if err := requireID("sessionID", sessionID); err != nil {
		return err
	}
	return c.doIdempotent(ctx, http.MethodDelete, "/v1/sessions/"+url.PathEscape(sessionID), nil, nil, c.idempotencyKey())
}
