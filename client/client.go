// Package client is a typed client for the daemon's Local API (docs/api.md). It takes an
// *http.Client from the caller, so it doesn't depend on how the local transport dials.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"syscall"

	"github.com/awojtas/agentbus/wire"
)

// ErrNotRunning wraps a request that found no daemon listening.
var ErrNotRunning = errors.New("agentbus daemon isn't running on this host")

// maxResponse bounds a response body; an inbox or session list is far smaller.
const maxResponse = 16 << 20

type Client struct {
	hc   *http.Client
	base string
	// token is sent as a bearer token when set: the broker's host authenticates its daemons.
	token string
	// broker marks a client of the broker, whose dial failures don't mean the local daemon is down.
	broker bool
}

func New(hc *http.Client, baseURL string) *Client {
	return &Client{hc: hc, base: strings.TrimRight(baseURL, "/")}
}

func (c *Client) Config(ctx context.Context) (wire.Config, error) {
	var out wire.Config
	err := c.do(ctx, http.MethodGet, "/v1/config", nil, &out)
	return out, err
}

func (c *Client) Register(ctx context.Context, r wire.Registration) (wire.Session, error) {
	var out wire.Session
	err := c.do(ctx, http.MethodPost, "/v1/register", r, &out)
	return out, err
}

func (c *Client) Unregister(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodPost, "/v1/unregister", struct {
		ID string `json:"id"`
	}{id}, nil)
}

func (c *Client) Sessions(ctx context.Context) ([]wire.Session, error) {
	var out []wire.Session
	err := c.do(ctx, http.MethodGet, "/v1/sessions", nil, &out)
	return out, err
}

func (c *Client) Send(ctx context.Context, r wire.SendRequest) (wire.Message, error) {
	var out wire.Message
	err := c.do(ctx, http.MethodPost, "/v1/send", r, &out)
	return out, err
}

// Queue is Send without waiting for the delivery result, for a caller that can't wait, such as a
// hook: the answer is the message as stored.
func (c *Client) Queue(ctx context.Context, r wire.SendRequest) (wire.Message, error) {
	var out wire.Message
	err := c.do(ctx, http.MethodPost, "/v1/send?wait=0", r, &out)
	return out, err
}

func (c *Client) Inbox(ctx context.Context, r wire.InboxRequest) ([]wire.Message, error) {
	var out []wire.Message
	err := c.do(ctx, http.MethodPost, "/v1/inbox", r, &out)
	return out, err
}

func (c *Client) Children(ctx context.Context, r wire.ChildrenRequest) ([]wire.Child, error) {
	var out []wire.Child
	err := c.do(ctx, http.MethodPost, "/v1/children", r, &out)
	return out, err
}

// Identity picks the variables the daemon names (wire.Config.IdentityVars) out of environ, which is
// in os.Environ's KEY=value form. Unset and empty variables are left out.
func Identity(vars []string, environ []string) wire.Identity {
	id := wire.Identity{}
	for _, v := range vars {
		if val := lookup(environ, v); val != "" {
			id[v] = val
		}
	}
	return id
}

func lookup(environ []string, key string) string {
	// The last occurrence wins, as it does for os.Getenv's source.
	val := ""
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok && k == key {
			val = v
		}
	}
	return val
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	_, err := c.exchange(ctx, method, path, in, out)
	return err
}

// exchange is do, also returning the answer's headers.
func (c *Client) exchange(ctx context.Context, method, path string, in, out any) (http.Header, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set(wire.ProtocolHeader, wire.ProtocolVersion)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		if !c.broker && notRunning(err) {
			return nil, fmt.Errorf("%w: %v", ErrNotRunning, err)
		}
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		e := &wire.Error{}
		if json.Unmarshal(data, e) != nil || e.Message == "" {
			// Not a wire.Error body (a proxy, or a daemon bug): keep the status so the caller still
			// sees a refusal rather than a decode failure.
			msg := strings.TrimSpace(string(data))
			if msg == "" {
				msg = resp.Status
			}
			e = &wire.Error{Code: e.Code, Message: msg}
		}
		return resp.Header, e
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return resp.Header, nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return resp.Header, fmt.Errorf("decode %s answer: %w", path, err)
	}
	return resp.Header, nil
}

// notRunning reports an error from dialing an endpoint nobody listens on: a missing socket file or
// a refused connection.
func notRunning(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) || refusedOS(err)
}
