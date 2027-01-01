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
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

func shortFollow(t *testing.T) {
	old, oldOld := followEvery, followOldEvery
	followEvery, followOldEvery = 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { followEvery, followOldEvery = old, oldOld })
}

// quickSends answers a send that has no result within 200ms as queued, once the broker has stored
// it, as the broker does after wire.SendWait, while the send itself carries on behind it.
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
			sent := func() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(rec.Code)
				w.Write(rec.Body.Bytes())
			}
			select {
			case <-done:
				sent()
				return
			case <-time.After(200 * time.Millisecond):
			}
			lb, _ := json.Marshal(wire.Lookup{Session: p.From})
			for {
				ir := httptest.NewRequest(http.MethodPost, "/v1/inbox", bytes.NewReader(lb))
				ir.Header = r.Header.Clone()
				irec := httptest.NewRecorder()
				next.ServeHTTP(irec, ir)
				var msgs []wire.Message
				json.Unmarshal(irec.Body.Bytes(), &msgs)
				if i := slices.IndexFunc(msgs, func(m wire.Message) bool { return m.ID == p.ID }); i >= 0 {
					w.Header().Set("Content-Type", "application/json")
					json.NewEncoder(w).Encode(msgs[i])
					return
				}
				select {
				case <-done:
					sent()
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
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
	h.stop()
	// No longer followed, so it can't give one later either.
	if fs, err := loadFollows(filepath.Join(h.dir, "followed.json")); err != nil || len(fs.m) != 0 {
		t.Fatalf("followed = %v, %v, want none", fs.m, err)
	}
}

// A held message's owner may still deny it, which is a failure its sender hasn't heard of.
func TestDeniedAfterHeldGivesANotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	longReceiptWait(t)
	h := start(t)
	alice := h.alice(t)
	h.claude.answerWith("held")
	if m := h.sendFrom(t, alice, "m1", "recv"); m.State != wire.StateHeld {
		t.Fatalf("state = %s, want held", m.State)
	}
	h.claude.receipt("denied")
	d, ok := h.nextWithin(t, 5*time.Second, alice)
	if !ok {
		t.Fatal("no notice")
	}
	if !strings.Contains(d.Text, "because denied") {
		t.Errorf("notice lacks the reason:\n%s", d.Text)
	}
}

// Nobody can approve a held message once its session has ended, so its sender hears that instead.
func TestHeldMessageWhoseRecipientEndsGivesOneNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	old := syncEvery
	syncEvery = 50 * time.Millisecond
	t.Cleanup(func() { syncEvery = old })
	longReceiptWait(t)
	h := start(t)
	alice := h.alice(t)
	h.claude.answerWith("held")
	if m := h.sendFrom(t, alice, "m1", "recv"); m.State != wire.StateHeld {
		t.Fatalf("state = %s, want held", m.State)
	}
	h.claude.end()
	d, ok := h.nextWithin(t, 5*time.Second, alice)
	if !ok {
		t.Fatal("no notice")
	}
	for _, want := range []string{"[agentbus notice", "couldn't confirm", "h1/recv", "isn't known"} {
		if !strings.Contains(d.Text, want) {
			t.Errorf("notice lacks %q:\n%s", want, d.Text)
		}
	}
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateDelivered})
	if again, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a second notice: %+v", again)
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
	dir := t.TempDir()
	reg, err := loadRegistry(filepath.Join(dir, "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	followed, err := loadFollows(filepath.Join(dir, "followed.json"))
	if err != nil {
		t.Fatal(err)
	}
	logs := &records{}
	log := slog.New(logs)
	return &daemon{
		ctx: context.Background(), cfg: Config{Host: "h1"}, log: log, reg: reg, followed: followed,
		claude: &claude{dir: t.TempDir(), log: log, waiting: map[string]chan receipt{}},
		seen:   map[string]time.Time{}, queues: map[string][]wire.Message{}, running: map[string]bool{},
		reports: map[string][]wire.StateUpdate{}, early: map[string][]wire.StateUpdate{},
		asked: map[string]chan struct{}{}, handed: &handed{path: filepath.Join(t.TempDir(), "handed.json"), m: map[string]handover{}},
	}, logs
}

var failed = wire.Message{ID: "m1", Thread: "t1", From: "alice", To: "bob", ToHost: "h2", ToTitle: "bob",
	State: wire.StateFailed, Reason: "the session has ended"}

// queuedAs is m as it was when its send answered.
func queuedAs(m wire.Message) wire.Message {
	m.State, m.Reason = wire.StateQueued, ""
	return m
}

func TestSenderThatHasEndedGetsNoNotice(t *testing.T) {
	t.Run("unregistered", func(t *testing.T) {
		d, logs := bareDaemon(t)
		d.follow(queuedAs(failed))
		d.notify(failed)
		d.wg.Wait()
		if len(d.followed.m) != 0 {
			t.Fatal("still following the send of a sender that has gone")
		}
		if len(d.queues) != 0 || len(logs.msgs) != 0 {
			t.Fatalf("queues = %v, logs = %v", d.queues, logs.msgs)
		}
	})
	t.Run("process gone", func(t *testing.T) {
		d, logs := bareDaemon(t)
		if err := d.reg.put(d.identify(wire.Registration{ID: "alice", Title: "alice", Harness: wire.HarnessClaude,
			Handle: wire.Handle{ClaudeSocket: "/nonexistent.sock", PID: 1 << 30}}), "alice"); err != nil {
			t.Fatal(err)
		}
		d.follow(queuedAs(failed))
		d.notify(failed)
		d.wg.Wait()
		if len(d.followed.m) != 0 {
			t.Fatal("still following the send of a sender that has gone")
		}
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
	if len(d.followed.m) != maxFollowed {
		t.Fatalf("following %d sends, want %d", len(d.followed.m), maxFollowed)
	}
	// One followed past followFor is dropped without asking the broker, which this daemon hasn't.
	d.followed.m = map[string]*followedSend{"old": {ID: "old", Thread: "t", Until: time.Now().Add(-time.Second)}}
	d.checkFollowed(context.Background())
	if len(d.followed.m) != 0 || len(d.queues) != 0 || len(logs.msgs) != 0 {
		t.Fatalf("followed = %v, queues = %v, logs = %v", d.followed.m, d.queues, logs.msgs)
	}
}

func TestNoticeIsFramedAsFromAgentbus(t *testing.T) {
	n := notice(failed)
	if !isNotice(n.ID) || n.To != "alice" {
		t.Fatalf("notice = %+v", n)
	}
	if got := frame(n, sentAt(n.Sent, time.Now())); got != n.Text || !strings.HasPrefix(got, "[agentbus notice") {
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

// oneNotice takes the next delivery to alice, fails unless it is the notice for id, and fails if
// another follows, before or after a restart.
func (h *harness) oneNotice(t *testing.T, alice, id string) {
	t.Helper()
	d, ok := h.nextWithin(t, 5*time.Second, alice)
	if !ok {
		t.Fatal("no notice")
	}
	if d.ID != noticePrefix+id {
		t.Fatalf("delivery = %+v, want the notice for %s", d, id)
	}
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateDelivered})
	if again, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a second notice: %+v", again)
	}
	h.stop()
	h.restart()
	if again, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a second notice after a restart: %+v", again)
	}
}

func TestSendFollowedAcrossARestart(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	if m := h.sendFrom(t, alice, "m1", "recv"); m.State != wire.StateQueued {
		t.Fatalf("state = %s, want queued", m.State)
	}
	h.stop()
	h.restart()
	h.claude.end()
	h.waitStateOf(t, alice, "m1", wire.StateFailed)
	h.oneNotice(t, alice, "m1")
}

// The notice waits for a busy sender, here one that doesn't poll, and a restart meanwhile keeps it.
func TestNoticeABusySenderHasntTakenSurvivesARestart(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	h.sendFrom(t, alice, "m1", "recv")
	h.claude.end()
	h.waitStateOf(t, alice, "m1", wire.StateFailed)
	// Long enough for the daemon to see the failure and queue the notice.
	time.Sleep(10 * followEvery)
	h.stop()
	h.restart()
	h.oneNotice(t, alice, "m1")
}

// pass restarts the daemon as if the followed send id had been sent by earlier than it was.
func (h *harness) pass(t *testing.T, id string, by time.Duration) {
	t.Helper()
	h.stop()
	fs, err := loadFollows(filepath.Join(h.dir, "followed.json"))
	if err != nil {
		t.Fatal(err)
	}
	f, ok := fs.m[id]
	if !ok {
		t.Fatalf("%s isn't kept as followed", id)
	}
	f.Until = f.Until.Add(-by)
	if err := fs.saveLocked(); err != nil {
		t.Fatal(err)
	}
	h.restart()
}

// elsewhere lists bob on h2, a workstation whose daemon never takes its messages, as waiting on a person.
func (h *harness) elsewhere(t *testing.T) {
	t.Helper()
	if err := h.bus.Sync(context.Background(), "h2", []wire.Report{{ID: "bob", Title: "bob",
		Harness: wire.HarnessClaude, Status: wire.StatusBusy, Waiting: true}}); err != nil {
		t.Fatal(err)
	}
}

func TestSendStillQueuedGivesItsSenderOneNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	m := h.sendFrom(t, alice, "m1", "recv")
	if m.State != wire.StateQueued {
		t.Fatalf("state = %s, want queued", m.State)
	}
	h.pass(t, "m1", tellAfter-time.Minute)
	if d, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a notice before %s: %+v", tellAfter, d)
	}
	h.pass(t, "m1", time.Minute)
	h.oneNotice(t, alice, "waiting:m1")

	// Two hours pass, and it fails: its sender hears that too.
	h.pass(t, "m1", 2*time.Hour)
	h.claude.end()
	h.waitStateOf(t, alice, "m1", wire.StateFailed)
	h.oneNotice(t, alice, "m1")
}

func TestWaitingNoticeSaysWhyAndHowToWithdraw(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.elsewhere(t)
	m := h.sendFrom(t, alice, "m1", "h2/bob")
	h.pass(t, "m1", tellAfter)
	d, ok := h.nextWithin(t, 5*time.Second, alice)
	if !ok {
		t.Fatal("no notice")
	}
	for _, want := range []string{"[agentbus notice", "message m1 to h2/bob on thread " + m.Thread, "still queued",
		"h2/bob is waiting on a person", "don't send it again", "`agentbus withdraw m1`"} {
		if !strings.Contains(d.Text, want) {
			t.Errorf("notice lacks %q:\n%s", want, d.Text)
		}
	}
}

// Its sender already knows, and would be told to do what it has done.
func TestSendBeingWithdrawnGivesNoWaitingNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.elsewhere(t)
	h.sendFrom(t, alice, "m1", "h2/bob")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if m, err := h.bus.Withdraw(ctx, "m1", wire.Withdrawal{From: alice}); err == nil {
		t.Fatalf("withdraw = %+v with nobody to settle it", m)
	}
	h.pass(t, "m1", tellAfter)
	if d, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a notice for a message being withdrawn: %+v", d)
	}
}

// A sender that doesn't poll is busy, so the notice waits for it, and can stop being true meanwhile.
func TestWaitingNoticeIsDroppedOnceTheMessageIsDelivered(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	h.sendFrom(t, alice, "m1", "recv")
	h.pass(t, "m1", tellAfter)
	// Long enough for the daemon to queue the notice.
	time.Sleep(10 * followEvery)
	h.claude.setStatus("idle")
	h.waitStateOf(t, alice, "m1", wire.StateDelivered)
	time.Sleep(10 * followEvery)
	if d, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a notice for a delivered message: %+v", d)
	}
}

func TestWaitingNoticeWaitsForASenderThatHasEnded(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.elsewhere(t)
	h.sendFrom(t, alice, "m1", "h2/bob")
	if err := h.cl.Unregister(context.Background(), alice); err != nil {
		t.Fatal(err)
	}
	h.pass(t, "m1", tellAfter)
	if d, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a notice for a sender that has ended: %+v", d)
	}
	// Back under the same ID, it is told.
	h.alice(t)
	h.oneNotice(t, alice, "waiting:m1")
}

// A refused notice is given up after its tries, and the send is still followed for its outcome.
func TestRefusedWaitingNoticeIsTriedAgain(t *testing.T) {
	d, _ := bareDaemon(t)
	if err := d.reg.put(d.identify(wire.Registration{ID: "alice", Title: "alice", Harness: wire.HarnessOther}), "alice"); err != nil {
		t.Fatal(err)
	}
	m := queuedAs(failed)
	d.follow(m)
	f := d.followed.m["m1"]
	f.Until = f.Until.Add(-tellAfter)
	at := time.Now()
	for i := 1; i <= maxNoticeTries; i++ {
		if !d.followed.untold("m1", at) {
			t.Fatalf("not due before try %d", i)
		}
		d.tell(m, nil)
		d.wg.Wait()
		if d.followed.untold("m1", time.Now()) {
			t.Fatalf("due again at once after try %d", i)
		}
		at = time.Now().Add(followOldEvery)
	}
	if f := d.followed.m["m1"]; f == nil || !f.Told || f.tries != 0 {
		t.Fatalf("followed = %+v, want it followed, told, and its outcome's tries unspent", f)
	}
}

func TestOldSendsAreLookedUpLessOften(t *testing.T) {
	now := time.Now()
	fs := &follows{path: filepath.Join(t.TempDir(), "followed.json"), m: map[string]*followedSend{
		"young": {ID: "young", Thread: "t1", Until: now.Add(followFor)},
		"old":   {ID: "old", Thread: "t2", Until: now.Add(followFor - 2*followYoung)},
	}}
	for _, tc := range []struct {
		after time.Duration
		want  int
	}{{0, 2}, {followEvery, 1}, {followOldEvery, 2}} {
		got, err := fs.due(now.Add(tc.after))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != tc.want || len(got["t1"]) != 1 {
			t.Errorf("due after %s = %v, want %d threads, the young send's among them", tc.after, got, tc.want)
		}
	}
}

func TestUnreadableFollowsStartEmpty(t *testing.T) {
	dir := t.TempDir()
	corrupt := filepath.Join(dir, "corrupt.json")
	if err := os.WriteFile(corrupt, []byte(`[{"id":`), 0o600); err != nil {
		t.Fatal(err)
	}
	// A directory in the file's place can't be read on Linux or Windows.
	unreadable := filepath.Join(dir, "unreadable.json")
	if err := os.Mkdir(unreadable, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{corrupt, unreadable} {
		fs, err := loadFollows(path)
		if err == nil {
			t.Errorf("%s: no error", path)
		}
		if fs == nil || fs.m == nil || len(fs.m) != 0 {
			t.Errorf("%s: follows = %+v, want an empty list", path, fs)
		}
	}
}

func TestFollowsFileHoldsNoTextAndIsUserOnly(t *testing.T) {
	d, logs := bareDaemon(t)
	d.follow(wire.Message{ID: "m1", Thread: "t1", State: wire.StateQueued, Text: "a secret"})
	data, err := os.ReadFile(d.followed.path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"m1"`) || strings.Contains(string(data), "secret") {
		t.Errorf("file = %s", data)
	}
	info, err := os.Stat(d.followed.path)
	if err != nil {
		t.Fatal(err)
	}
	// On Windows the directory's DACL guards it, which internal/endpoint tests.
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v, want 0600", info.Mode().Perm())
	}
	if len(logs.msgs) != 0 {
		t.Errorf("logs = %v", logs.msgs)
	}
}

// Until the host has listed its sessions, a sender the daemon doesn't know may be one of them.
func TestSenderTheHostHasYetToListStaysFollowed(t *testing.T) {
	d, _ := bareDaemon(t)
	d.cfg.Discover = func(context.Context) ([]wire.Registration, error) { return nil, nil }
	d.follow(queuedAs(failed))
	d.notify(failed)
	if len(d.followed.m) != 1 {
		t.Fatal("stopped following before the host listed its sessions")
	}
	d.discover(context.Background())
	d.notify(failed)
	if len(d.followed.m) != 0 {
		t.Fatal("still following once the host doesn't list the sender")
	}
}

// A live sender's harness can refuse a notice for now or for good, so it is tried a few times.
func TestRefusedNoticeIsTriedAgain(t *testing.T) {
	d, _ := bareDaemon(t)
	if err := d.reg.put(d.identify(wire.Registration{ID: "alice", Title: "alice", Harness: wire.HarnessOther}), "alice"); err != nil {
		t.Fatal(err)
	}
	d.follow(queuedAs(failed))
	for i := 1; i <= maxNoticeTries; i++ {
		if len(d.followed.m) != 1 {
			t.Fatalf("stopped following before try %d", i)
		}
		d.notify(failed)
		d.wg.Wait()
	}
	if len(d.followed.m) != 0 {
		t.Fatalf("still following after %d tries", maxNoticeTries)
	}
}
