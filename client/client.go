// Package client is a typed client for the daemon's Local API (docs/api.md), and, through
// NewBroker, for the Broker API. It takes an *http.Client from the caller, so it doesn't depend on
// how the local transport dials.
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
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/wire"
)

// ErrNotRunning wraps a request that found no daemon listening. It is local.ErrNotRunning, so it
// also matches local.Client finding no daemon.
var ErrNotRunning = endpoint.ErrNotRunning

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

// Withdraw takes back a message the caller sent, answering as Broker.Withdraw does. Asking again is
// safe.
func (c *Client) Withdraw(ctx context.Context, r wire.WithdrawRequest) (wire.Message, error) {
	var out wire.Message
	err := c.do(ctx, http.MethodPost, "/v1/withdraw", r, &out)
	return out, err
}

func (c *Client) Inbox(ctx context.Context, r wire.InboxRequest) ([]wire.Message, error) {
	var out []wire.Message
	err := c.do(ctx, http.MethodPost, "/v1/inbox", r, &out)
	return out, err
}

// Threads lists a page of threads, newest activity first: those session (an ID, title or
// host/title) is in when it is set, and those after the page whose Next is before when it is set. A
// limit of 0 is the broker's default.
func (c *Client) Threads(ctx context.Context, session, before string, limit int) (wire.ThreadPage, error) {
	var out wire.ThreadPage
	err := c.do(ctx, http.MethodGet, "/v1/threads"+threadsQuery(session, before, limit), nil, &out)
	return out, err
}

// FindThreads lists a page of the threads f keeps, newest activity first. before and limit are as for
// Threads. A server too old to filter refuses this client's protocol.
func (c *Client) FindThreads(ctx context.Context, f wire.ThreadFilter, before string, limit int) (wire.ThreadPage, error) {
	v := threadsValues(f.Session, before, limit)
	if f.Text != "" {
		v.Set("text", f.Text)
	}
	if f.Group != "" {
		v.Set("group", f.Group)
	}
	if f.NoReply != 0 {
		v.Set("noReply", f.NoReply.String())
	}
	var out wire.ThreadPage
	err := c.do(ctx, http.MethodGet, "/v1/threads"+query(v), nil, &out)
	return out, err
}

// FailedThreads lists the agents' messages that failed in the last since, newest first, those stats
// counts as failed: each is its thread with Last that message, so a thread appears once for each.
// session, before and limit are as for Threads; a since of 0 is wire.DefaultStatsPeriod. A server
// that ignores the request, being too old for it, is refused with wire.ErrUnsupported.
func (c *Client) FailedThreads(ctx context.Context, session, before string, since time.Duration, limit int) (wire.ThreadPage, error) {
	var out wire.ThreadPage
	if err := c.do(ctx, http.MethodGet, "/v1/threads"+failedQuery(session, before, since, limit), nil, &out); err != nil {
		return out, err
	}
	return out, c.onlyFailed(out)
}

// onlyFailed refuses a page holding a message that isn't failed: a server from before the failed
// parameter ignores it and lists every thread.
func (c *Client) onlyFailed(page wire.ThreadPage) error {
	for _, th := range page.Threads {
		if th.Last.State != wire.StateFailed {
			return c.ignored("--failed")
		}
	}
	return nil
}

// ignored refuses the answer of a server that took no notice of what threads' flag asks for.
func (c *Client) ignored(flag string) error {
	server := "daemon"
	if c.broker {
		server = "broker"
	}
	return &wire.Error{Code: wire.ErrUnsupported, Message: "the " + server + " is too old for threads " + flag + ": " +
		"it listed every thread instead; update it to a release that speaks protocol " + wire.ProtocolVersion}
}

// QueuedThreads lists every message still queued, a person's included, oldest first: each is its
// thread with Last that message and Queued set, so a thread appears once for each. session, before and
// limit are as for Threads. A server that ignores the request, being too old for it, is refused with
// wire.ErrUnsupported.
func (c *Client) QueuedThreads(ctx context.Context, session, before string, limit int) (wire.ThreadPage, error) {
	v := threadsValues(session, before, limit)
	v.Set("queued", "true")
	var out wire.ThreadPage
	if err := c.do(ctx, http.MethodGet, "/v1/threads"+query(v), nil, &out); err != nil {
		return out, err
	}
	for _, th := range out.Threads {
		if th.Queued == nil {
			return out, c.ignored("--queued")
		}
	}
	return out, nil
}

// Thread returns thread id's newest limit messages, oldest first, and the version to pass as since
// to wait, up to wire.PollWait, for its next change. A limit of 0 is wire.MaxThreadPage.
func (c *Client) Thread(ctx context.Context, id string, limit int, since string) (wire.ThreadView, string, error) {
	v := url.Values{}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	if since != "" {
		v.Set("since", since)
	}
	path := "/v1/threads/" + url.PathEscape(id)
	if len(v) > 0 {
		path += "?" + v.Encode()
	}
	var out wire.ThreadView
	h, err := c.exchange(ctx, http.MethodGet, path, nil, &out)
	if err != nil {
		return wire.ThreadView{}, "", err
	}
	return out, h.Get(wire.VersionHeader), nil
}

// Post is a person's message into a thread. The daemon refuses it from a registered session.
func (c *Client) Post(ctx context.Context, thread string, r wire.PersonPostRequest) ([]wire.Message, error) {
	var out []wire.Message
	err := c.do(ctx, http.MethodPost, "/v1/threads/"+url.PathEscape(thread)+"/post", r, &out)
	return out, err
}

// Mute mutes or unmutes a thread or a session. The daemon refuses it from a registered session.
func (c *Client) Mute(ctx context.Context, r wire.MuteRequest) error {
	return c.do(ctx, http.MethodPost, "/v1/mute", r, nil)
}

// Stats reports how the messages sent in the last since fared; 0 is wire.DefaultStatsPeriod.
func (c *Client) Stats(ctx context.Context, since time.Duration) (wire.Stats, error) {
	path := "/v1/stats"
	if since != 0 {
		path += "?since=" + url.QueryEscape(since.String())
	}
	var out wire.Stats
	err := c.do(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func threadsQuery(session, before string, limit int) string {
	return query(threadsValues(session, before, limit))
}

func failedQuery(session, before string, since time.Duration, limit int) string {
	v := threadsValues(session, before, limit)
	// Empty is the broker's default.
	v.Set("failed", "")
	if since != 0 {
		v.Set("failed", since.String())
	}
	return query(v)
}

func threadsValues(session, before string, limit int) url.Values {
	v := url.Values{}
	if session != "" {
		v.Set("session", session)
	}
	if before != "" {
		v.Set("before", before)
	}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	return v
}

func query(v url.Values) string {
	if len(v) == 0 {
		return ""
	}
	return "?" + v.Encode()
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
			// A server from before a route answers it 404 with no wire.Error (docs/embedding.md,
			// Wire protocol).
			if resp.StatusCode == http.StatusNotFound && e.Code == "" {
				e = &wire.Error{Code: wire.ErrUnsupported, Message: method + " " + path + " isn't served there: " + msg}
			}
		}
		e.Status = resp.StatusCode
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
