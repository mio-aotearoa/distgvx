// Package client is the HTTP client that the distgvx CLI uses.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// Client talks to one coordinator.
type Client struct {
	Base  string
	Token string
	HTTP  *http.Client
}

// New returns a client for base, for example http://127.0.0.1:7777. conf is for
// an https base; nil uses the system roots.
func New(base, token string, conf *tls.Config) *Client {
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = conf
	return &Client{Base: strings.TrimRight(base, "/"), Token: token, HTTP: &http.Client{Transport: tr}}
}

// StatusError is an error answer of the coordinator.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string { return e.Message }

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

// followPatience is how long Follow waits for a coordinator that stopped
// answering, and followCall bounds one read, which the coordinator answers
// within 25 s. Both are variables for the tests.
var (
	followPatience = time.Minute
	followCall     = 40 * time.Second
)

// Follow passes the output of a process to emit until the process ends, and
// returns the last page. It survives a coordinator restart: the process goes on
// without the coordinator, and its node reports it again.
func (c *Client) Follow(ctx context.Context, pid int32, emit func([]api.LogRecord)) (api.LogPage, error) {
	from := 0
	epoch := ""
	var failingSince time.Time
	for {
		callCtx, cancel := context.WithTimeout(ctx, followCall)
		page, err := c.Logs(callCtx, pid, from, true)
		cancel()
		if err != nil {
			var se *StatusError
			final := errors.As(err, &se) && se.Code != http.StatusNotFound && se.Code < 500
			if failingSince.IsZero() {
				failingSince = time.Now()
			}
			// Without one good page this is a wrong PID or a wrong address.
			if final || epoch == "" || ctx.Err() != nil || time.Since(failingSince) > followPatience {
				return page, err
			}
			select {
			case <-ctx.Done():
				return page, ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		failingSince = time.Time{}
		if epoch != "" && page.Epoch != epoch {
			// Another coordinator numbered these records. Read all of them.
			epoch, from = page.Epoch, 0
			continue
		}
		epoch, from = page.Epoch, page.Next
		emit(page.Records)
		if page.Done {
			return page, nil
		}
	}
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
	req.Header.Set(api.VersionHeader, strconv.Itoa(api.APIVersion))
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
			return &StatusError{resp.StatusCode, e.Error}
		}
		return &StatusError{resp.StatusCode, strings.TrimSpace(string(raw))}
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode answer: %w", err)
		}
	}
	return nil
}
