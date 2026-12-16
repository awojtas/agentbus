package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

func shortFollow(t *testing.T) {
	old := followEvery
	followEvery = 50 * time.Millisecond
	t.Cleanup(func() { followEvery = old })
}

// quickSends answers a send that has no result within 200ms as queued, as the broker does after
// wire.SendWait, while the send itself carries on behind it.
func quickSends(t *testing.T) func(http.Handler) http.Handler {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/send" {
				next.ServeHTTP(w, r)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var p wire.Post
			json.Unmarshal(body, &p)
			req := r.Clone(ctx)
			req.Body = io.NopCloser(bytes.NewReader(body))
			rec := httptest.NewRecorder()
			done := make(chan struct{})
			go func() { next.ServeHTTP(rec, req); close(done) }()
			select {
			case <-done:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(rec.Code)
				w.Write(rec.Body.Bytes())
				return
			case <-time.After(200 * time.Millisecond):
			}
			lb, _ := json.Marshal(wire.Lookup{Session: p.From})
			ir := httptest.NewRequest(http.MethodPost, "/v1/inbox", bytes.NewReader(lb))
			ir.Header = r.Header.Clone()
			irec := httptest.NewRecorder()
			next.ServeHTTP(irec, ir)
			var msgs []wire.Message
			json.Unmarshal(irec.Body.Bytes(), &msgs)
			i := slices.IndexFunc(msgs, func(m wire.Message) bool { return m.ID == p.ID })
			if i < 0 {
				t.Errorf("message %s wasn't stored", p.ID)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(msgs[i])
		})
	}
}

// alice registers an OpenCode session to send from, whose notices this test's process polls for.
func (h *harness) alice(t *testing.T) string {
	return h.openCode(t, "ses_alice", "alice")
}

func (h *harness) sendFrom(t *testing.T, from, id, to string) wire.Message {
	t.Helper()
	m, err := h.cl.Send(context.Background(), wire.SendRequest{ID: id, From: wire.Identity{idVar: from}, To: to, Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestFailedSendGivesItsSenderOneNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	m := h.sendFrom(t, alice, "m1", "recv")
	if m.State != wire.StateQueued {
		t.Fatalf("state = %s, want queued", m.State)
	}
	h.claude.end()
	h.waitStateOf(t, alice, "m1", wire.StateFailed)

	d, ok := h.nextWithin(t, 5*time.Second, alice)
	if !ok {
		t.Fatal("no notice")
	}
	for _, want := range []string{"[agentbus notice", "h1/recv", "thread " + m.Thread, "the session has ended", "agentbus list"} {
		if !strings.Contains(d.Text, want) {
			t.Errorf("notice lacks %q:\n%s", want, d.Text)
		}
	}
	if strings.Contains(d.Text, "agent message from") {
		t.Errorf("notice reads as a session's message:\n%s", d.Text)
	}
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateDelivered})
	if again, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a second notice: %+v", again)
	}
	view, _, err := h.bus.Thread(context.Background(), m.Thread, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Messages) != 1 || view.Messages[0].ID != "m1" {
		t.Fatalf("thread = %+v, want only m1", view.Messages)
	}
}

func TestDeliveredSendGivesNoNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	if m := h.sendFrom(t, alice, "m1", "recv"); m.State != wire.StateQueued {
		t.Fatalf("state = %s, want queued", m.State)
	}
	h.claude.setStatus("idle")
	h.waitStateOf(t, alice, "m1", wire.StateDelivered)
	if d, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a notice for a delivered message: %+v", d)
	}
}

// A held message's owner may still deny it, which is a failure its sender hasn't heard of.
func TestDeniedAfterHeldGivesANotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := start(t)
	alice := h.alice(t)
	h.claude.answerWith("held", "denied")
	if m := h.sendFrom(t, alice, "m1", "recv"); m.State != wire.StateHeld {
		t.Fatalf("state = %s, want held", m.State)
	}
	d, ok := h.nextWithin(t, 5*time.Second, alice)
	if !ok {
		t.Fatal("no notice")
	}
	if !strings.Contains(d.Text, "because denied") {
		t.Errorf("notice lacks the reason:\n%s", d.Text)
	}
}

// records keeps the log records above debug.
type records struct {
	mu   sync.Mutex
	msgs []string
}

func (r *records) Enabled(context.Context, slog.Level) bool { return true }
func (r *records) Handle(_ context.Context, rec slog.Record) error {
	if rec.Level > slog.LevelDebug {
		r.mu.Lock()
		r.msgs = append(r.msgs, rec.Message)
		r.mu.Unlock()
	}
	return nil
}
func (r *records) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *records) WithGroup(string) slog.Handler      { return r }

// bareDaemon is a daemon with no broker, so anything that reports to one panics.
func bareDaemon(t *testing.T) (*daemon, *records) {
	reg, err := loadRegistry(filepath.Join(t.TempDir(), "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	logs := &records{}
	log := slog.New(logs)
	return &daemon{
		ctx: context.Background(), cfg: Config{Host: "h1"}, log: log, reg: reg,
		claude: &claude{dir: t.TempDir(), log: log, waiting: map[string]chan receipt{}},
		seen:   map[string]time.Time{}, queues: map[string][]wire.Message{}, running: map[string]bool{},
		followed: map[string]followedSend{},
	}, logs
}

var failed = wire.Message{ID: "m1", Thread: "t1", From: "alice", To: "bob", ToHost: "h2", ToTitle: "bob",
	State: wire.StateFailed, Reason: "the session has ended"}

func TestSenderThatHasEndedGetsNoNotice(t *testing.T) {
	t.Run("unregistered", func(t *testing.T) {
		d, logs := bareDaemon(t)
		d.notify(failed)
		d.wg.Wait()
		if len(d.queues) != 0 || len(logs.msgs) != 0 {
			t.Fatalf("queues = %v, logs = %v", d.queues, logs.msgs)
		}
	})
	t.Run("process gone", func(t *testing.T) {
		d, logs := bareDaemon(t)
		if err := d.reg.put(wire.Registration{ID: "alice", Title: "alice", Harness: wire.HarnessClaude,
			Handle: wire.Handle{ClaudeSocket: "/nonexistent.sock", PID: 1 << 30}}, "alice"); err != nil {
			t.Fatal(err)
		}
		d.notify(failed)
		d.wg.Wait()
		if len(logs.msgs) != 0 {
			t.Fatalf("logs = %v", logs.msgs)
		}
	})
}

func TestFollowingIsBounded(t *testing.T) {
	d, logs := bareDaemon(t)
	for i := range maxFollowed + 1 {
		d.follow(wire.Message{ID: "m" + strconv.Itoa(i), Thread: "t", State: wire.StateQueued})
	}
	if len(d.followed) != maxFollowed {
		t.Fatalf("following %d sends, want %d", len(d.followed), maxFollowed)
	}
	// One followed past followFor is dropped without asking the broker, which this daemon hasn't.
	d.followed = map[string]followedSend{"old": {m: wire.Message{ID: "old", Thread: "t"}, until: time.Now().Add(-time.Second)}}
	d.checkFollowed(context.Background())
	if len(d.followed) != 0 || len(d.queues) != 0 || len(logs.msgs) != 0 {
		t.Fatalf("followed = %v, queues = %v, logs = %v", d.followed, d.queues, logs.msgs)
	}
}

func TestNoticeIsFramedAsFromAgentbus(t *testing.T) {
	n := notice(failed)
	if !isNotice(n.ID) || n.To != "alice" {
		t.Fatalf("notice = %+v", n)
	}
	if got := frame(n); got != n.Text || !strings.HasPrefix(got, "[agentbus notice") {
		t.Errorf("frame = %q", got)
	}
	if got := sender(n); got != "agentbus" {
		t.Errorf("sender = %q", got)
	}
	u := failed
	u.State, u.Reason = wire.StateUnconfirmed, "OpenCode's agentbus plugin didn't report the delivery"
	if txt := notice(u).Text; !strings.Contains(txt, "couldn't confirm") || !strings.Contains(txt, u.Reason) ||
		strings.Contains(txt, "No reply will come") {
		t.Errorf("unconfirmed notice = %q", txt)
	}
	f := failed
	f.Reason = ""
	if txt := notice(f).Text; strings.Contains(txt, ": .") || !strings.Contains(txt, "failed. No reply will come") {
		t.Errorf("notice without a reason = %q", txt)
	}
}

// A notice's ID marks its result as the daemon's own, so a message can't take one.
func TestSendCantTakeANoticeID(t *testing.T) {
	h := start(t)
	_, err := h.send(noticePrefix+"m1", "recv", "hi")
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Fatalf("send = %v, want bad_request", err)
	}
}
