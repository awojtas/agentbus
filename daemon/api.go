package daemon

import (
	"errors"
	"net/http"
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
	mux.HandleFunc("POST /v1/children", d.handleChildren)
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
	if err := d.reg.put(reg); err != nil {
		httpx.Error(w, err)
		return
	}
	// Reported by the sync loop, not here: a hook registers as its session starts, and the session
	// shouldn't wait on the broker.
	d.requestSync()
	httpx.JSON(w, http.StatusOK, wire.Session{
		ID: reg.ID, Host: d.cfg.Host, Title: reg.Title, Group: reg.Group, Harness: reg.Harness,
		ParentID: reg.ParentID, Status: d.status(reg), LastSeen: time.Now().UTC(),
	})
}

func validRegistration(r wire.Registration) error {
	bad := func(msg string) error { return &wire.Error{Code: wire.ErrBadRequest, Message: msg} }
	switch {
	case r.ID == "" || len(r.ID) > maxTitle:
		return bad("a session needs an id of at most 200 bytes")
	case r.Title == "" || len(r.Title) > maxTitle:
		return bad("a session needs a title of at most 200 bytes")
	case len(r.Group) > maxTitle || len(r.ParentID) > maxTitle:
		return bad("group and parent are at most 200 bytes")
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
	post := wire.Post{
		ID: req.ID, From: from, To: req.To, Thread: req.Thread, Kind: req.Kind, Urgent: req.Urgent, Text: req.Text,
	}
	send := d.cfg.Broker.Send
	if r.URL.Query().Get("wait") == "0" {
		send = d.cfg.Broker.Queue
	}
	m, err := send(r.Context(), post)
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

func (d *daemon) handleChildren(w http.ResponseWriter, r *http.Request) {
	var req wire.ChildrenRequest
	if !httpx.Decode(w, r, &req) {
		return
	}
	from, err := d.sender(req.From)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	out, err := d.cfg.Broker.Children(r.Context(), wire.Lookup{Session: from})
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
