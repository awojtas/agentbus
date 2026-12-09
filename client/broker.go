package client

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/awojtas/agentbus/wire"
)

// Broker is a typed client for the Broker API (docs/api.md), which a daemon calls.
type Broker struct {
	c Client
}

// NewBroker calls the broker at baseURL, the prefix its host mounts it under, sending token as a
// bearer token.
func NewBroker(hc *http.Client, baseURL, token string) *Broker {
	return &Broker{c: Client{hc: hc, base: strings.TrimRight(baseURL, "/"), token: token, broker: true}}
}

// Sync reports reports as all of host's sessions.
func (b *Broker) Sync(ctx context.Context, host string, reports []wire.Report) error {
	if reports == nil {
		reports = []wire.Report{}
	}
	return b.c.do(ctx, http.MethodPut, "/v1/hosts/"+url.PathEscape(host)+"/sessions", reports, nil)
}

// Pending returns host's queued messages and the version to pass as since next time. With since
// empty it answers at once; otherwise the broker holds it until something changes or
// wire.PollWait passes.
func (b *Broker) Pending(ctx context.Context, host, since string) ([]wire.Message, string, error) {
	path := "/v1/hosts/" + url.PathEscape(host) + "/pending"
	if since != "" {
		path += "?since=" + url.QueryEscape(since)
	}
	var out []wire.Message
	h, err := b.c.exchange(ctx, http.MethodGet, path, nil, &out)
	if err != nil {
		return nil, "", err
	}
	return out, h.Get(wire.VersionHeader), nil
}

func (b *Broker) Sessions(ctx context.Context) ([]wire.Session, error) {
	var out []wire.Session
	err := b.c.do(ctx, http.MethodGet, "/v1/sessions", nil, &out)
	return out, err
}

func (b *Broker) Send(ctx context.Context, p wire.Post) (wire.Message, error) {
	var out wire.Message
	err := b.c.do(ctx, http.MethodPost, "/v1/send", p, &out)
	return out, err
}

// Queue is Send without waiting for the delivery result: the answer is the message as stored.
func (b *Broker) Queue(ctx context.Context, p wire.Post) (wire.Message, error) {
	var out wire.Message
	err := b.c.do(ctx, http.MethodPost, "/v1/send?wait=0", p, &out)
	return out, err
}

func (b *Broker) Inbox(ctx context.Context, l wire.Lookup) ([]wire.Message, error) {
	var out []wire.Message
	err := b.c.do(ctx, http.MethodPost, "/v1/inbox", l, &out)
	return out, err
}

func (b *Broker) Children(ctx context.Context, l wire.Lookup) ([]wire.Child, error) {
	var out []wire.Child
	err := b.c.do(ctx, http.MethodPost, "/v1/children", l, &out)
	return out, err
}

// SetState reports message id's delivery result.
func (b *Broker) SetState(ctx context.Context, id string, u wire.StateUpdate) error {
	return b.c.do(ctx, http.MethodPut, "/v1/messages/"+url.PathEscape(id)+"/state", u, nil)
}
