package broker

import (
	"context"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/internal/httpx"
	"github.com/awojtas/agentbus/v3/wire"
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

// NewServer serves store, and from now on removes from it what is past its retention period
// (Store.SetRetention), at once and then hourly, until it closes.
func NewServer(store *Store) *Server {
	store.startPruning()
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
	mux.HandleFunc("PUT /v1/messages/{id}/state", s.handleState)
	mux.HandleFunc("GET /v1/threads", s.handleThreads)
	mux.HandleFunc("GET /v1/threads/{id}", s.handleThread)
	mux.HandleFunc("POST /v1/threads/{id}/post", s.handlePost)
	mux.HandleFunc("POST /v1/mute", s.handleMute)
	mux.HandleFunc("GET /v1/stats", s.handleStats)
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
	if err := s.store.syncHost(r.Context(), h, reports); err != nil {
		httpx.Error(w, err)
		return
	}
	settled, err := s.store.settleHeld(r.Context())
	if err != nil {
		httpx.Error(w, err)
		return
	}
	if settled > 0 {
		s.changes.bump()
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
	ver, ok := s.awaitChange(w, r)
	if !ok {
		return
	}
	msgs, err := s.store.pending(r.Context(), h)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	w.Header().Set(wire.VersionHeader, strconv.FormatUint(ver, 10))
	httpx.JSON(w, http.StatusOK, msgs)
}

// awaitChange holds a request carrying since, the VersionHeader of an earlier answer, for up to
// pollWait until the change counter moves past it, and returns the counter to answer with. It
// answers a malformed since itself, and returns false then or when the request ends first.
func (s *Server) awaitChange(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	ver, changed := s.changes.current()
	v := r.URL.Query().Get("since")
	if v == "" {
		return ver, true
	}
	since, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		httpx.Error(w, refuse(wire.ErrBadRequest, "malformed since %q", v))
		return 0, false
	}
	if since == ver && !s.wait(r.Context(), changed, s.pollWait) {
		return 0, false
	}
	ver, _ = s.changes.current()
	return ver, true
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
	m, err := s.store.send(r.Context(), p.From, wire.SendRequest{
		ID: p.ID, To: p.To, Role: p.Role, Group: p.Group, Thread: p.Thread, Kind: p.Kind, Text: p.Text,
	})
	if err != nil {
		httpx.Error(w, err)
		return
	}
	s.changes.bump()
	// Only the answer to the send carries Picked; a re-read stored copy doesn't, so put it back.
	picked := m.Picked
	t := time.NewTimer(s.sendWait)
	defer t.Stop()
	for m.State == wire.StateQueued {
		// Take the channel before reading, so a change between the two isn't missed.
		_, changed := s.changes.current()
		if m, err = s.store.message(r.Context(), m.ID); err != nil {
			httpx.Error(w, err)
			return
		}
		m.Picked = picked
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
	out, err := s.store.inbox(r.Context(), l.Session, l.Limit)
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
	if err := s.store.setState(r.Context(), r.PathValue("id"), u.State, u.Reason); err != nil {
		httpx.Error(w, err)
		return
	}
	s.changes.bump()
	w.WriteHeader(http.StatusNoContent)
}

// limit reads the limit query parameter, answering a malformed one itself.
func limit(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return 0, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		httpx.Error(w, refuse(wire.ErrBadRequest, "malformed limit %q", v))
		return 0, false
	}
	return n, true
}

func (s *Server) handleThreads(w http.ResponseWriter, r *http.Request) {
	n, ok := limit(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	var page wire.ThreadPage
	var err error
	if q.Has("failed") {
		d, ok := failedPeriod(w, q.Get("failed"))
		if !ok {
			return
		}
		page, err = s.store.failed(r.Context(), q.Get("session"), q.Get("before"), fromNanos(now()).Add(-d), n)
	} else {
		page, err = s.store.threads(r.Context(), q.Get("session"), q.Get("before"), n)
	}
	if err != nil {
		httpx.Error(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, page)
}

// failedPeriod is the period failed names, as a Go duration; empty is stats' default.
func failedPeriod(w http.ResponseWriter, v string) (time.Duration, bool) {
	if v == "" {
		return wire.DefaultStatsPeriod, true
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		httpx.Error(w, refuse(wire.ErrBadRequest, "failed is a period such as 24h, not %q", v))
		return 0, false
	}
	return d, true
}

// handleThread answers one thread, held as handlePending is when it carries since.
func (s *Server) handleThread(w http.ResponseWriter, r *http.Request) {
	n, ok := limit(w, r)
	if !ok {
		return
	}
	ver, ok := s.awaitChange(w, r)
	if !ok {
		return
	}
	v, err := s.store.thread(r.Context(), r.PathValue("id"), n)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	w.Header().Set(wire.VersionHeader, strconv.FormatUint(ver, 10))
	httpx.JSON(w, http.StatusOK, v)
}

// handlePost stores a person's post and answers at once: a person watches the thread for the
// result rather than waiting on it.
func (s *Server) handlePost(w http.ResponseWriter, r *http.Request) {
	var p wire.PersonPost
	if !httpx.Decode(w, r, &p) {
		return
	}
	msgs, err := s.store.post(r.Context(), r.PathValue("id"), p)
	if err != nil {
		httpx.Error(w, err)
		return
	}
	s.changes.bump()
	httpx.JSON(w, http.StatusOK, msgs)
}

func (s *Server) handleMute(w http.ResponseWriter, r *http.Request) {
	var m wire.Mute
	if !httpx.Decode(w, r, &m) {
		return
	}
	if err := s.store.mute(r.Context(), m); err != nil {
		httpx.Error(w, err)
		return
	}
	s.changes.bump()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	d, ok := httpx.Since(w, r)
	if !ok {
		return
	}
	st, err := s.store.Stats(r.Context(), fromNanos(now()).Add(-d))
	if err != nil {
		httpx.Error(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, st)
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
