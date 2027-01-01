package client

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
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

func (b *Broker) Inbox(ctx context.Context, l wire.Lookup) ([]wire.Message, error) {
	var out []wire.Message
	err := b.c.do(ctx, http.MethodPost, "/v1/inbox", l, &out)
	return out, err
}

// Withdraw takes back message id for its sender. The answer is withdrawn, or still queued and
// withdrawing when the recipient's daemon hasn't settled it; one no longer queued is refused with
// wire.ErrTooLate.
func (b *Broker) Withdraw(ctx context.Context, id string, w wire.Withdrawal) (wire.Message, error) {
	var out wire.Message
	err := b.c.do(ctx, http.MethodPost, "/v1/messages/"+url.PathEscape(id)+"/withdraw", w, &out)
	return out, err
}

// SetState reports message id's delivery result.
func (b *Broker) SetState(ctx context.Context, id string, u wire.StateUpdate) error {
	return b.c.do(ctx, http.MethodPut, "/v1/messages/"+url.PathEscape(id)+"/state", u, nil)
}

// Threads lists a page of threads, newest activity first: those session is in when it is set, and
// those after the page whose Next is before when it is set. A limit of 0 is the broker's default.
func (b *Broker) Threads(ctx context.Context, session, before string, limit int) (wire.ThreadPage, error) {
	var out wire.ThreadPage
	err := b.c.do(ctx, http.MethodGet, "/v1/threads"+threadsQuery(session, before, limit), nil, &out)
	return out, err
}

// FindThreads lists a page of the threads f keeps, as Client.FindThreads does.
func (b *Broker) FindThreads(ctx context.Context, f wire.ThreadFilter, before string, limit int) (wire.ThreadPage, error) {
	return b.c.FindThreads(ctx, f, before, limit)
}

// FailedThreads lists the agents' messages that failed in the last since, newest first, as
// Client.FailedThreads does.
func (b *Broker) FailedThreads(ctx context.Context, session, before string, since time.Duration, limit int) (wire.ThreadPage, error) {
	return b.c.FailedThreads(ctx, session, before, since, limit)
}

// QueuedThreads lists every message still queued, oldest first, as Client.QueuedThreads does.
func (b *Broker) QueuedThreads(ctx context.Context, session, before string, limit int) (wire.ThreadPage, error) {
	return b.c.QueuedThreads(ctx, session, before, limit)
}

// Thread returns thread id's newest limit messages, and the version to pass as since to wait for
// its next change.
func (b *Broker) Thread(ctx context.Context, id string, limit int, since string) (wire.ThreadView, string, error) {
	return b.c.Thread(ctx, id, limit, since)
}

// Post is a person's message into thread.
func (b *Broker) Post(ctx context.Context, thread string, p wire.PersonPost) ([]wire.Message, error) {
	var out []wire.Message
	err := b.c.do(ctx, http.MethodPost, "/v1/threads/"+url.PathEscape(thread)+"/post", p, &out)
	return out, err
}

// Mute mutes or unmutes a thread or a session.
func (b *Broker) Mute(ctx context.Context, m wire.Mute) error {
	return b.c.do(ctx, http.MethodPost, "/v1/mute", m, nil)
}

// Stats reports how the messages sent in the last since fared; 0 is wire.DefaultStatsPeriod.
func (b *Broker) Stats(ctx context.Context, since time.Duration) (wire.Stats, error) {
	return b.c.Stats(ctx, since)
}
