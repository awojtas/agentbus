package broker

import (
	"context"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/awojtas/agentbus/internal/httpx"
	"github.com/awojtas/agentbus/wire"
)

// hostPattern bounds a host name, which arrives in a path.
var hostPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// Server serves the Broker API (docs/api.md) over a Store. It does no authentication: the host
// mounting it puts it behind its own.
type Server struct {
	store   *Store
	changes changes
	// sendWait and pollWait are wire.SendWait and wire.PollWait, shortened by tests.
	sendWait, pollWait time.Duration
}

func NewServer(store *Store) *Server {
	s := &Server{store: store, sendWait: wire.SendWait, pollWait: wire.PollWait}
	// Start the counter somewhere a daemon's since from before a restart is unlikely to match.
	s.changes.ver = uint64(time.Now().UnixNano())
	return s
}

// Handler serves the Broker API's routes, from /v1/ on. Mount it with http.StripPrefix to put it
// under a prefix.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/hosts/{host}/sessions", s.handleSync)
	mux.HandleFunc("GET /v1/hosts/{host}/pending", s.handlePending)
	mux.HandleFunc("GET /v1/sessions", s.handleSessions)
	mux.HandleFunc("POST /v1/send", s.handleSend)
	mux.HandleFunc("POST /v1/inbox", s.handleInbox)
	mux.HandleFunc("POST /v1/children", s.handleChildren)
	mux.HandleFunc("PUT /v1/messages/{id}/state", s.handleState)
	return httpx.Protocol(mux)
}

func host(w http.ResponseWriter, r *http.Request) (string, bool) {
	h := r.PathValue("host")
	if !hostPattern.MatchString(h) {
		httpx.Error(w, refuse(wire.ErrBadRequest, "malformed host %q", h))
		return "", false
	}
	return h, true
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	h, ok := host(w, r)
	if !ok {
		return
	}
	var reports []wire.Report
	if !httpx.Decode(w, r, &reports) {
		return
	}
	if err := s.store.SyncHost(r.Context(), h, reports); err != nil {
		httpx.Error(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handlePending answers host's queued messages. A poll carrying since, the VersionHeader of the
// previous answer, is held for up to pollWait until the change counter moves past it; one without
// since, or with a since from before a restart, is answered at once.
func (s *Server) handlePending(w http.ResponseWriter, r *http.Request) {
	h, ok := host(w, r)
	if !ok {
		return
	}
	ver, changed := s.changes.current()
	if v := r.URL.Query().Get("since"); v != "" {
		since, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			httpx.Error(w, refuse(wire.ErrBadRequest, "malformed since %q", v))
			return
		}
		if since == ver && !s.wait(r.Context(), changed, s.pollWait) {
			return
		}
		ver, _ = s.changes.current()
	}
	msgs, err := s.store.Pending(r.Context(), h)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	w.Header().Set(wire.VersionHeader, strconv.FormatUint(ver, 10))
	httpx.JSON(w, http.StatusOK, msgs)
}

// wait waits for changed or d, and reports false if ctx ended first.
func (s *Server) wait(ctx context.Context, changed <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-changed:
	case <-t.C:
	case <-ctx.Done():
		return false
	}
	return true
}

func (s *Server) handleSessions(w http.ResponseWriter, r *http.Request) {
	out, err := s.store.Sessions(r.Context())
	if err != nil {
		httpx.Error(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, out)
}

// handleSend stores the message, then waits up to sendWait for the recipient's daemon to report a
// result; a message still queued then is answered as queued.
func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	var p wire.Post
	if !httpx.Decode(w, r, &p) {
		return
	}
	m, err := s.store.Send(r.Context(), p.From, wire.SendRequest{
		ID: p.ID, To: p.To, Thread: p.Thread, Kind: p.Kind, Urgent: p.Urgent, Text: p.Text,
	})
	if err != nil {
		httpx.Error(w, err)
		return
	}
	s.changes.bump()
	if r.URL.Query().Get("wait") == "0" {
		httpx.JSON(w, http.StatusOK, m)
		return
	}
	t := time.NewTimer(s.sendWait)
	defer t.Stop()
	for m.State == wire.StateQueued {
		// Take the channel before reading, so a change between the two isn't missed.
		_, changed := s.changes.current()
		if m, err = s.store.Message(r.Context(), m.ID); err != nil {
			httpx.Error(w, err)
			return
		}
		if m.State != wire.StateQueued {
			break
		}
		select {
		case <-changed:
		case <-t.C:
			httpx.JSON(w, http.StatusOK, m)
			return
		case <-r.Context().Done():
			return
		}
	}
	httpx.JSON(w, http.StatusOK, m)
}

func (s *Server) handleInbox(w http.ResponseWriter, r *http.Request) {
	var l wire.Lookup
	if !httpx.Decode(w, r, &l) {
		return
	}
	out, err := s.store.Inbox(r.Context(), l.Session, l.Limit)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, out)
}

func (s *Server) handleChildren(w http.ResponseWriter, r *http.Request) {
	var l wire.Lookup
	if !httpx.Decode(w, r, &l) {
		return
	}
	out, err := s.store.Children(r.Context(), l.Session)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, out)
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	var u wire.StateUpdate
	if !httpx.Decode(w, r, &u) {
		return
	}
	if err := s.store.SetState(r.Context(), r.PathValue("id"), u.State, u.Reason); err != nil {
		httpx.Error(w, err)
		return
	}
	s.changes.bump()
	w.WriteHeader(http.StatusNoContent)
}

// changes is a counter that moves on every send and state change, with a channel closed when it
// next moves, so a waiter can wake without polling the database.
type changes struct {
	mu   sync.Mutex
	ver  uint64
	next chan struct{}
}

func (c *changes) current() (uint64, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.next == nil {
		c.next = make(chan struct{})
	}
	return c.ver, c.next
}

func (c *changes) bump() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ver++
	if c.next != nil {
		close(c.next)
	}
	c.next = make(chan struct{})
}
