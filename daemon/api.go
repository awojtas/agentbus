package daemon

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/awojtas/agentbus/internal/httpx"
	"github.com/awojtas/agentbus/wire"
)

func (d *daemon) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/config", d.handleConfig)
	mux.HandleFunc("POST /v1/register", d.handleRegister)
	mux.HandleFunc("POST /v1/unregister", d.handleUnregister)
	mux.HandleFunc("GET /v1/sessions", d.handleSessions)
	mux.HandleFunc("POST /v1/send", d.handleSend)
	mux.HandleFunc("POST /v1/inbox", d.handleInbox)
	return httpx.Protocol(mux)
}

func (d *daemon) handleConfig(w http.ResponseWriter, r *http.Request) {
	httpx.JSON(w, http.StatusOK, wire.Config{Protocol: wire.ProtocolVersion, Host: d.cfg.Host, IdentityVars: d.cfg.IdentityVars})
}

func (d *daemon) handleRegister(w http.ResponseWriter, r *http.Request) {
	var reg wire.Registration
	if !httpx.Decode(w, r, &reg) {
		return
	}
	if err := validRegistration(reg); err != nil {
		httpx.Error(w, err)
		return
	}
	d.registering.Lock()
	reg.Title = d.uniqueTitle(reg)
	err := d.reg.put(reg)
	d.registering.Unlock()
	if err != nil {
		httpx.Error(w, err)
		return
	}
	// Reported by the sync loop, not here: a hook registers as its session starts, and the session
	// shouldn't wait on the broker.
	d.requestSync()
	httpx.JSON(w, http.StatusOK, wire.Session{
		ID: reg.ID, Host: d.cfg.Host, Title: reg.Title, Group: reg.Group, Harness: reg.Harness,
		Status: d.status(reg), LastSeen: time.Now().UTC(),
	})
}

func validRegistration(r wire.Registration) error {
	bad := func(msg string) error { return &wire.Error{Code: wire.ErrBadRequest, Message: msg} }
	switch {
	case r.ID == "" || len(r.ID) > maxName:
		return bad(fmt.Sprintf("a session needs an id of at most %d bytes", maxName))
	case r.Title == "" || len(r.Title) > maxName:
		return bad(fmt.Sprintf("a session needs a title of at most %d bytes", maxName))
	case len(r.Group) > maxName:
		return bad(fmt.Sprintf("a group is at most %d bytes", maxName))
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
	found, err := d.reg.remove(body.ID)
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
// as at registration.
func (d *daemon) sender(id wire.Identity) (string, error) {
	for _, v := range d.cfg.IdentityVars {
		if val := id[v]; val != "" {
			if _, ok := d.lookup(val); ok {
				return val, nil
			}
			return "", &wire.Error{Code: wire.ErrUnknownSender, Message: "this session (" + val + ") isn't registered with agentbus on " + d.cfg.Host}
		}
	}
	return "", &wire.Error{Code: wire.ErrUnknownSender, Message: "no session identity in the request"}
}

func (d *daemon) handleSessions(w http.ResponseWriter, r *http.Request) {
	out, err := d.cfg.Broker.Sessions(r.Context())
	answer(w, out, err)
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
	m, err := d.cfg.Broker.Send(r.Context(), wire.Post{
		ID: req.ID, From: from, To: req.To, Thread: req.Thread, Kind: req.Kind, Text: req.Text,
	})
	answer(w, m, err)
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
	answer(w, out, err)
}

// answer passes on the broker's answer: its refusal as it gave it, and a failure to reach it as the
// daemon's own.
func answer(w http.ResponseWriter, v any, err error) {
	var we *wire.Error
	switch {
	case err == nil:
		httpx.JSON(w, http.StatusOK, v)
	case errors.As(err, &we):
		httpx.Error(w, we)
	default:
		httpx.JSON(w, http.StatusBadGateway, wire.Error{Code: wire.ErrInternal, Message: "the broker didn't answer: " + err.Error()})
	}
}

// uniqueTitle is reg's title, or, when another live session on this host already has it, the title
// with the first free -2, -3… after it: a title is how a session is messaged, so two on one host
// can't share one. A session registering again keeps the suffix it was given while that stays free.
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
	for n := 2; ; n++ {
		if t := reg.Title + "-" + strconv.Itoa(n); !taken[t] {
			return t
		}
	}
}
