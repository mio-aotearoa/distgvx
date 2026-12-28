// Package client is the HTTP client that the distgvx CLI uses.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// Client talks to one coordinator.
type Client struct {
	Base  string
	Token string
	HTTP  *http.Client
}

// New returns a client for base, for example http://127.0.0.1:7777.
func New(base, token string) *Client {
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	return &Client{Base: strings.TrimRight(base, "/"), Token: token, HTTP: &http.Client{}}
}

// Start places a new process.
func (c *Client) Start(ctx context.Context, req api.StartRequest) (api.Process, error) {
	var p api.Process
	err := c.do(ctx, http.MethodPost, "/v1/processes", req, &p)
	return p, err
}

// Processes returns the process table.
func (c *Client) Processes(ctx context.Context) ([]api.Process, error) {
	var out []api.Process
	err := c.do(ctx, http.MethodGet, "/v1/processes", nil, &out)
	return out, err
}

// Process returns one process.
func (c *Client) Process(ctx context.Context, pid int32) (api.Process, error) {
	var p api.Process
	err := c.do(ctx, http.MethodGet, fmt.Sprintf("/v1/processes/%d", pid), nil, &p)
	return p, err
}

// Logs reads buffered output from an index. With wait set it blocks until new
// output exists or the server times out.
func (c *Client) Logs(ctx context.Context, pid int32, from int, wait bool) (api.LogPage, error) {
	path := fmt.Sprintf("/v1/processes/%d/logs?from=%d", pid, from)
	if wait {
		path += "&wait=1"
	}
	var page api.LogPage
	err := c.do(ctx, http.MethodGet, path, nil, &page)
	return page, err
}

// Signal delivers a POSIX signal to a process.
func (c *Client) Signal(ctx context.Context, pid int32, sig string) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/v1/processes/%d/signal", pid),
		api.SignalRequest{Signal: sig}, nil)
}

// Cluster returns the nodes and the shared paths.
func (c *Client) Cluster(ctx context.Context) (api.ClusterInfo, error) {
	var info api.ClusterInfo
	err := c.do(ctx, http.MethodGet, "/v1/cluster", nil, &info)
	return info, err
}

// Health checks an unauthenticated endpoint.
func (c *Client) Health(ctx context.Context) (api.Health, error) {
	var h api.Health
	err := c.do(ctx, http.MethodGet, "/healthz", nil, &h)
	return h, err
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set(api.TokenHeader, c.Token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode >= 300 {
		var e api.Error
		if json.Unmarshal(raw, &e) == nil && e.Error != "" {
			return fmt.Errorf("%s", e.Error)
		}
		return fmt.Errorf("%s", strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode answer: %w", err)
		}
	}
	return nil
}
