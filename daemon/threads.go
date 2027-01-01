package daemon

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/awojtas/agentbus/v3/internal/httpx"
	"github.com/awojtas/agentbus/v3/wire"
)

// A person's routes: reading threads is open to any caller, as the CLI's other reads are, but a
// post or a mute is refused from a registered session, so an agent can't pass for a person to get
// past the broker's limits.

func (d *daemon) handleThreads(w http.ResponseWriter, r *http.Request) {
	n, ok := limit(w, r)
	if !ok {
		return
	}
	l, ok := httpx.Threads(w, r)
	if !ok {
		return
	}
	l.Session = d.ids().out(l.Session)
	var out wire.ThreadPage
	var err error
	flags := ""
	switch {
	case l.Failed != 0:
		flags = "--failed"
		// A broker that ignores failed is refused by FailedThreads itself, saying so.
		out, err = d.cfg.Broker.FailedThreads(r.Context(), l.Session, l.Before, l.Failed, n)
	case l.Queued:
		flags = "--queued"
		// As for failed.
		out, err = d.cfg.Broker.QueuedThreads(r.Context(), l.Session, l.Before, n)
	case l.Text != "" || l.Group != "" || l.NoReply != 0:
		flags = "--text, --group and --no-reply"
		out, err = d.cfg.Broker.FindThreads(r.Context(), l.ThreadFilter, l.Before, n)
	default:
		out, err = d.cfg.Broker.Threads(r.Context(), l.Session, l.Before, n)
	}
	var we *wire.Error
	if flags != "" && errors.As(err, &we) && we.Code == wire.ErrProtocol && olderPeer(we.Message) {
		err = &wire.Error{Code: wire.ErrUnsupported, Message: "the broker is too old for threads " + flags + ": update it to a " +
			"release that speaks protocol " + wire.ProtocolVersion + " (it answered: " + we.Message + ")"}
	}
	d.answer(w, out, err)
}

func (d *daemon) handleThread(w http.ResponseWriter, r *http.Request) {
	n, ok := limit(w, r)
	if !ok {
		return
	}
	out, ver, err := d.cfg.Broker.Thread(r.Context(), r.PathValue("id"), n, r.URL.Query().Get("since"))
	if err == nil {
		w.Header().Set(wire.VersionHeader, ver)
	}
	d.answer(w, out, err)
}

func (d *daemon) handlePost(w http.ResponseWriter, r *http.Request) {
	var req wire.PersonPostRequest
	if !httpx.Decode(w, r, &req) {
		return
	}
	if err := d.person(req.From); err != nil {
		httpx.Error(w, err)
		return
	}
	out, err := d.cfg.Broker.Post(r.Context(), r.PathValue("id"), wire.PersonPost{ID: req.ID, To: d.ids().out(req.To), Text: req.Text})
	if err != nil && !refused(err) && !unreached(err) {
		err = unsure("", err.Error())
	}
	d.answer(w, out, err)
}

func (d *daemon) handleMute(w http.ResponseWriter, r *http.Request) {
	var req wire.MuteRequest
	if !httpx.Decode(w, r, &req) {
		return
	}
	if err := d.person(req.From); err != nil {
		httpx.Error(w, err)
		return
	}
	err := d.cfg.Broker.Mute(r.Context(), wire.Mute{Thread: req.Thread, Session: d.ids().out(req.Session), Muted: req.Muted})
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	d.answer(w, nil, err)
}

// person refuses a caller whose identity names a session registered here.
func (d *daemon) person(id wire.Identity) error {
	if val := id.Session(d.cfg.IdentityVars); val != "" {
		if _, ok := d.lookup(val); ok {
			return &wire.Error{Code: wire.ErrNotPerson, Message: "this is agent session " + val +
				"'s environment; only a person posts into a thread or mutes, from outside any agent session"}
		}
	}
	return nil
}

func limit(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return 0, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		httpx.Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "malformed limit " + strconv.Quote(v)})
		return 0, false
	}
	return n, true
}
