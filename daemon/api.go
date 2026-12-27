package daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/internal/httpx"
	"github.com/awojtas/agentbus/v3/internal/release"
	"github.com/awojtas/agentbus/v3/internal/title"
	"github.com/awojtas/agentbus/v3/wire"
)

func (d *daemon) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/config", d.handleConfig)
	mux.HandleFunc("POST /v1/register", d.handleRegister)
	mux.HandleFunc("POST /v1/unregister", d.handleUnregister)
	mux.HandleFunc("GET /v1/sessions", d.handleSessions)
	mux.HandleFunc("POST /v1/send", d.handleSend)
	mux.HandleFunc("POST /v1/withdraw", d.handleWithdraw)
	mux.HandleFunc("POST /v1/inbox", d.handleInbox)
	mux.HandleFunc("POST /v1/deliveries/next", d.handleNext)
	mux.HandleFunc("POST /v1/deliveries/result", d.handleResult)
	mux.HandleFunc("GET /v1/threads", d.handleThreads)
	mux.HandleFunc("GET /v1/threads/{id}", d.handleThread)
	mux.HandleFunc("POST /v1/threads/{id}/post", d.handlePost)
	mux.HandleFunc("POST /v1/mute", d.handleMute)
	mux.HandleFunc("GET /v1/stats", d.handleStats)
	checked := httpx.Protocol(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Config answers any protocol, so a CLI this daemon refuses can still learn what it speaks
		// and say which side is older. Its answer's shape is promised across majors.
		if r.Method == http.MethodGet && r.URL.Path == "/v1/config" {
			mux.ServeHTTP(w, r)
			return
		}
		checked.ServeHTTP(w, r)
	})
}

func (d *daemon) handleConfig(w http.ResponseWriter, r *http.Request) {
	httpx.JSON(w, http.StatusOK, wire.Config{Protocol: wire.ProtocolVersion, Release: release.Version(), Host: d.cfg.Host, IdentityVars: d.cfg.IdentityVars})
}

func (d *daemon) handleRegister(w http.ResponseWriter, r *http.Request) {
	var reg wire.Registration
	if !httpx.Decode(w, r, &reg) {
		return
	}
	reg.Title = title.Clean(reg.Title)
	if err := validRegistration(reg); err != nil {
		httpx.Error(w, err)
		return
	}
	d.registering.Lock()
	asked := reg.Title
	reg.Title = d.uniqueTitle(reg)
	sess := d.identify(reg)
	err := d.reg.put(sess, asked)
	d.registering.Unlock()
	if err != nil {
		httpx.Error(w, err)
		return
	}
	// Reported by the sync loop, not here: a hook registers as its session starts, and the session
	// shouldn't wait on the broker.
	d.requestSync()
	httpx.JSON(w, http.StatusOK, wire.Session{
		ID: reg.ID, Host: d.cfg.Host, Title: reg.Title, Group: reg.Group, Roles: reg.Roles, Purpose: reg.Purpose, Harness: reg.Harness,
		Status: d.status(sess), LastSeen: time.Now().UTC(),
	})
}

func validRegistration(r wire.Registration) error {
	bad := func(msg string) error { return &wire.Error{Code: wire.ErrBadRequest, Message: msg} }
	switch {
	case r.ID == "" || len(r.ID) > wire.MaxName:
		return bad(fmt.Sprintf("a session needs an id of at most %d bytes", wire.MaxName))
	case r.Title == "" || len(r.Title) > wire.MaxName:
		return bad(fmt.Sprintf("a session needs a title of at most %d bytes", wire.MaxName))
	case len(r.Group) > wire.MaxName:
		return bad(fmt.Sprintf("a group is at most %d bytes", wire.MaxName))
	}
	if err := wire.ValidRoles(r.Roles); err != nil {
		return bad(err.Error())
	}
	if err := wire.ValidPurpose(r.Purpose); err != nil {
		return bad(err.Error())
	}
	if len(r.Subagents) > wire.MaxSubagents {
		return bad(fmt.Sprintf("a session lists at most %d subagents", wire.MaxSubagents))
	}
	for _, id := range r.Subagents {
		if id == "" || len(id) > wire.MaxName {
			return bad(fmt.Sprintf("a subagent's id is 1 to %d bytes", wire.MaxName))
		}
	}
	switch r.Harness {
	case wire.HarnessClaude:
		if r.Handle.ClaudeSocket == "" || r.Handle.PID <= 0 {
			return bad("a Claude Code session needs its messaging socket and process ID")
		}
	case wire.HarnessCodex:
		if r.Handle.CodexThread == "" {
			return bad("a Codex session needs its thread ID")
		}
	case wire.HarnessOpenCode, wire.HarnessOther:
	default:
		return bad("unknown harness " + string(r.Harness))
	}
	return nil
}

func (d *daemon) handleUnregister(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID string `json:"id"`
	}
	if !httpx.Decode(w, r, &body) {
		return
	}
	// Under registering, so a retitle running now can't put the registration back.
	d.registering.Lock()
	found, err := d.reg.remove(body.ID)
	d.registering.Unlock()
	if err != nil {
		httpx.Error(w, err)
		return
	}
	if !found {
		httpx.Error(w, &wire.Error{Code: wire.ErrNotFound, Message: "no session " + body.ID + " is registered here"})
		return
	}
	d.requestSync()
	w.WriteHeader(http.StatusNoContent)
}

// sender resolves a caller's identity to its registered session: the first identity variable set,
// as at registration, by its broker ID.
func (d *daemon) sender(id wire.Identity) (string, error) {
	val := id.Session(d.cfg.IdentityVars)
	if val == "" {
		return "", &wire.Error{Code: wire.ErrUnknownSender, Message: "no session identity in the request"}
	}
	s, ok := d.lookup(val)
	// A caller whose own registration hasn't come yet can have the socket path of a session that ended.
	if !ok || s.bySocket() && s.replaced() {
		return "", &wire.Error{Code: wire.ErrUnknownSender, Message: "this session (" + val + ") isn't registered with agentbus on " + d.cfg.Host}
	}
	return s.Broker, nil
}

func (d *daemon) handleSessions(w http.ResponseWriter, r *http.Request) {
	out, err := d.cfg.Broker.Sessions(r.Context())
	for i, s := range out {
		if reg, ok := d.reg.get(s.ID); ok && s.Host == d.cfg.Host {
			out[i].Subagents = reg.Subagents
		}
	}
	d.answer(w, out, err)
}

func (d *daemon) handleSend(w http.ResponseWriter, r *http.Request) {
	var req wire.SendRequest
	if !httpx.Decode(w, r, &req) {
		return
	}
	from, err := d.sender(req.From)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	if isNotice(req.ID) {
		httpx.Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "a message id can't start with " + noticePrefix})
		return
	}
	if req.ID == "" {
		// The broker answers a repeated ID from the same sender with the message it stored, so a
		// retry with this ID can't send twice.
		req.ID = rand.Text()
	}
	m, err := d.sendRetrying(r.Context(), wire.Post{
		ID: req.ID, From: from, To: req.To, Role: req.Role, Group: req.Group, Thread: req.Thread, Kind: req.Kind, Text: req.Text,
	})
	if err == nil {
		d.follow(m)
	}
	d.answer(w, m, err)
}

var (
	// sendRetryFor is how long a send the broker didn't answer is retried for: long enough to ride
	// out a broker or relay restart. Tests shorten it.
	sendRetryFor = 20 * time.Second
	// sendDeadline bounds a send in all, retries and the broker's wait for the delivery result
	// included, so the daemon answers before the CLI stops waiting (endpoint.RequestTimeout).
	sendDeadline = wire.SendWait + 10*time.Second
	// sendBackoff is the first wait between a send's attempts, doubling up to sendBackoffMax.
	sendBackoff = 250 * time.Millisecond
)

const sendBackoffMax = 4 * time.Second

// sendRetrying sends p, retrying for sendRetryFor while the broker doesn't answer, and never once
// it refuses. When it gives up, its error, which answer puts after "the broker didn't answer: ",
// says whether the message can have reached the broker.
func (d *daemon) sendRetrying(ctx context.Context, p wire.Post) (wire.Message, error) {
	began := time.Now()
	ctx, cancel := context.WithTimeout(ctx, sendDeadline)
	defer cancel()
	backoff := sendBackoff
	// maybeSent is whether an attempt can have reached the broker without its answer reaching us.
	maybeSent := false
	for {
		m, err := d.cfg.Broker.Send(ctx, p)
		if err == nil || refused(err) {
			return m, err
		}
		maybeSent = maybeSent || !unreached(err)
		var why string
		switch {
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			why = fmt.Sprintf("not within %s", sendDeadline)
		case ctx.Err() != nil:
			return m, err
		case time.Since(began)+backoff > sendRetryFor:
			why = fmt.Sprintf("%v, for %s", err, sendRetryFor)
		default:
			d.log.Warn("agentbus: retrying a send the broker didn't answer", "id", p.ID, "err", err, "retry", backoff)
			if sleep(ctx, backoff) {
				backoff = min(backoff*2, sendBackoffMax)
				continue
			}
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return m, ctx.Err()
			}
			why = fmt.Sprintf("not within %s", sendDeadline)
		}
		if maybeSent {
			return m, unsure(p.ID, why)
		}
		return m, fmt.Errorf("%s; nothing was sent: send it again in a few minutes", why)
	}
}

// unsure is the error for a message that can have reached the broker without its answer reaching us.
// id is empty for a person's post, which can't be withdrawn.
func unsure(id, why string) error {
	if id == "" {
		return fmt.Errorf("%s, so the message may have been sent: check `agentbus threads` before sending it again", why)
	}
	return fmt.Errorf("%s, so message %s may have been sent: check `agentbus threads` before sending it again, "+
		"or take it back while it's queued with `agentbus withdraw %s`", why, id, id)
}

// unreached reports whether a failed send can't have reached the broker: the connection was never
// made, or something in front of the broker turned the request away. A proxy's 503 means it had no
// upstream to pass the request to, but its 502 or 504 can come after the broker took the message, as
// can the broker's own internal error.
func unreached(err error) bool {
	var oe *net.OpError
	var we *wire.Error
	return (errors.As(err, &oe) && oe.Op == "dial") || (errors.As(err, &we) && we.Code == "" &&
		(we.Status < http.StatusInternalServerError || we.Status == http.StatusServiceUnavailable))
}

// handleWithdraw takes back a message the caller sent. It isn't retried as a send is: asking again is
// safe, so the caller can.
func (d *daemon) handleWithdraw(w http.ResponseWriter, r *http.Request) {
	var req wire.WithdrawRequest
	if !httpx.Decode(w, r, &req) {
		return
	}
	from, err := d.sender(req.From)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	out, err := d.cfg.Broker.Withdraw(r.Context(), req.ID, wire.Withdrawal{From: from})
	d.answer(w, out, err)
}

func (d *daemon) handleInbox(w http.ResponseWriter, r *http.Request) {
	var req wire.InboxRequest
	if !httpx.Decode(w, r, &req) {
		return
	}
	from, err := d.sender(req.From)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	out, err := d.cfg.Broker.Inbox(r.Context(), wire.Lookup{Session: from, Limit: req.Limit})
	d.answer(w, out, err)
}

// handleNext is a harness plugin's long poll for a message to hand one of its idle sessions: 200
// with a wire.Delivery, or 204 when none came in time.
func (d *daemon) handleNext(w http.ResponseWriter, r *http.Request) {
	var p wire.DeliveryPoll
	if !httpx.Decode(w, r, &p) {
		return
	}
	bad := func(msg string) { httpx.Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: msg}) }
	if p.PID <= 0 {
		bad("a poll needs its process ID")
		return
	}
	if len(p.Idle) > maxPolled {
		bad(fmt.Sprintf("a poll lists at most %d sessions", maxPolled))
		return
	}
	for _, s := range p.Idle {
		if s == "" || len(s) > wire.MaxName {
			bad(fmt.Sprintf("a session ID is 1 to %d bytes", wire.MaxName))
			return
		}
	}
	del, ok := d.openCode.next(r.Context(), p)
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	httpx.JSON(w, http.StatusOK, del)
}

func (d *daemon) handleResult(w http.ResponseWriter, r *http.Request) {
	var res wire.DeliveryResult
	if !httpx.Decode(w, r, &res) {
		return
	}
	switch res.State {
	case wire.StateDelivered, wire.StateFailed, wire.StateQueued:
	default:
		httpx.Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "a result is delivered, failed or queued"})
		return
	}
	if len(res.Reason) > maxReason {
		res.Reason = res.Reason[:maxReason]
	}
	if !d.openCode.result(res) {
		httpx.Error(w, &wire.Error{Code: wire.ErrNotFound, Message: "message " + res.ID + " isn't waiting for a result"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleStats passes on the broker's report, saying so when the broker is too old to give one: it
// lacks the route, or refuses this daemon's protocol as newer than its own.
func (d *daemon) handleStats(w http.ResponseWriter, r *http.Request) {
	since, ok := httpx.Since(w, r)
	if !ok {
		return
	}
	out, err := d.cfg.Broker.Stats(r.Context(), since)
	var we *wire.Error
	if errors.As(err, &we) && (we.Code == wire.ErrUnsupported || we.Code == wire.ErrProtocol && olderPeer(we.Message)) {
		err = &wire.Error{Code: wire.ErrUnsupported, Message: "the broker is too old for stats: update it to a release " +
			"that speaks protocol " + wire.ProtocolVersion + " (it answered: " + we.Message + ")"}
	}
	d.answer(w, out, err)
}

// olderPeer reports whether msg, httpx.Protocol's refusal, names a protocol older than this end's.
func olderPeer(msg string) bool {
	return httpx.Older(httpx.Speaks(msg), wire.ProtocolVersion)
}

// answer passes on the broker's answer, with the IDs of this host's sessions as the local API has
// them: its refusal as it gave it, and a failure to reach it as the daemon's own.
func (d *daemon) answer(w http.ResponseWriter, v any, err error) {
	v = d.ids().answer(v, err)
	var we *wire.Error
	switch {
	case err == nil:
		httpx.JSON(w, http.StatusOK, v)
	case errors.As(err, &we):
		httpx.Error(w, we)
	default:
		httpx.JSON(w, http.StatusBadGateway, wire.Error{Code: wire.ErrInternal, Message: httpx.NoAnswer + err.Error()})
	}
}

// uniqueTitle is reg's title, or, when another live session on this host already has it, the title
// with the first free -2, -3… after it: a title is how a session is messaged, so two on one host
// can't share one. A session already suffixed keeps its suffix while the title stays taken, so it
// isn't renamed each time a lower one frees.
func (d *daemon) uniqueTitle(reg wire.Registration) string {
	registered, discovered := d.sessions()
	taken := map[string]bool{}
	for _, s := range append(registered, discovered...) {
		if s.ID != reg.ID && d.status(s) != wire.StatusGone {
			taken[s.Title] = true
		}
	}
	if !taken[reg.Title] {
		return reg.Title
	}
	if prev, ok := d.reg.get(reg.ID); ok && !taken[prev.Title] && strings.HasPrefix(prev.Title, reg.Title+"-") {
		if _, err := strconv.Atoi(strings.TrimPrefix(prev.Title, reg.Title+"-")); err == nil {
			return prev.Title
		}
	}
	return title.Free(reg.Title, taken)
}
