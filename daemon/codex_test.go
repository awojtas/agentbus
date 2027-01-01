package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// fakeCodexEnv names the directory a re-run of this test binary keeps its fake Codex queue in. Set,
// the binary is Codex's app-server rather than the tests (TestMain).
const fakeCodexEnv = "AGENTBUS_FAKE_CODEX"

func TestMain(m *testing.M) {
	if dir := os.Getenv(fakeCodexEnv); dir != "" {
		if err := fakeAppServer(dir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type fakeItem struct {
	ID       string `json:"id"`
	ClientID string `json:"clientUserMessageId"`
	Text     string `json:"text"`
}

// fakeAppServer answers the JSON-RPC calls the Codex adapter makes, keeping the queue in
// dir/queue.json. Every call is logged to dir/calls.
func fakeAppServer(dir string) error {
	queuePath := filepath.Join(dir, "queue.json")
	load := func() []fakeItem {
		var q []fakeItem
		data, _ := os.ReadFile(queuePath)
		json.Unmarshal(data, &q)
		return q
	}
	save := func(q []fakeItem) error {
		data, _ := json.Marshal(q)
		return os.WriteFile(queuePath, data, 0o600)
	}
	calls, err := os.OpenFile(filepath.Join(dir, "calls"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer calls.Close()
	enc := json.NewEncoder(os.Stdout)
	// A notification first, as the real server sends one, which the client must skip.
	enc.Encode(map[string]any{"method": "remoteControl/status/changed", "params": map[string]any{}})
	if flagged(dir, "down") {
		return errors.New("no state database")
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var req struct {
			ID     *int `json:"id"`
			Method string
			Params struct {
				ThreadID string `json:"threadId"`
				ClientID string `json:"clientUserMessageId"`
				Item     string `json:"queuedSubmissionId"`
				Input    []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
		}
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			return err
		}
		if req.ID == nil {
			continue
		}
		fmt.Fprintln(calls, req.Method)
		var result any = map[string]any{}
		refusal := ""
		switch req.Method {
		case "thread/queue/list":
			for flagged(dir, "hold") {
				time.Sleep(10 * time.Millisecond)
			}
			result = map[string]any{"data": load()}
		case "thread/queue/add":
			if flagged(dir, "refuse") {
				refusal = "thread not found"
				break
			}
			if flagged(dir, "lose") {
				return errors.New("out of memory")
			}
			q := load()
			item := fakeItem{ID: fmt.Sprintf("q%d", len(q)+1), ClientID: req.Params.ClientID, Text: req.Params.Input[0].Text}
			if err := save(append(q, item)); err != nil {
				return err
			}
			if flagged(dir, "die") {
				return errors.New("out of memory")
			}
			result = map[string]any{"queuedSubmission": item}
		case "thread/queue/update":
			q := load()
			i := slices.IndexFunc(q, func(it fakeItem) bool { return it.ID == req.Params.Item })
			if i < 0 {
				refusal = "queued submission not found: " + req.Params.Item
				break
			}
			q[i].Text = req.Params.Input[0].Text
			if err := save(q); err != nil {
				return err
			}
			result = map[string]any{"queuedSubmission": q[i]}
		case "thread/queue/delete":
			unlock := lockQueue(dir)
			q := load()
			kept := slices.DeleteFunc(slices.Clone(q), func(it fakeItem) bool { return it.ID == req.Params.Item })
			err := save(kept)
			unlock()
			if err != nil {
				return err
			}
			if os.Remove(filepath.Join(dir, "drop")) == nil {
				return errors.New("out of memory")
			}
			result = map[string]any{"deleted": len(kept) < len(q)}
		}
		if refusal != "" {
			enc.Encode(map[string]any{"id": *req.ID, "error": map[string]any{"code": -32600, "message": refusal}})
			continue
		}
		enc.Encode(map[string]any{"id": *req.ID, "result": result})
	}
	return nil
}

// flagged reports whether the test has set flag, which changes what the app-server does: "hold" has it
// hold its answers back, as one slow to start does; "down" has it stop before it answers anything;
// "refuse" has it refuse to queue a message; "lose" has it stop before it has queued one; "die" has it
// stop once it has, unanswered; and "drop" has it stop once it has deleted one, unanswered, and is cleared.
func flagged(dir, flag string) bool {
	_, err := os.Stat(filepath.Join(dir, flag))
	return err == nil
}

// lockQueue keeps the app-server's delete and a turn's start, in two processes, from both taking an
// item, as Codex's own store does.
func lockQueue(dir string) (unlock func()) {
	lock := filepath.Join(dir, "queue.lock")
	for os.Mkdir(lock, 0o700) != nil {
		time.Sleep(time.Millisecond)
	}
	return func() { os.Remove(lock) }
}

// fakeCodex is a Codex session: its thread's queue, kept by the fake app-server, and its rollout,
// which the test writes as Codex would.
type fakeCodex struct {
	t       *testing.T
	dir     string
	rollout string
	mu      sync.Mutex
	listed  bool
}

func newFakeCodex(t *testing.T) *fakeCodex {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	oldBin, oldPoll := codexBin, codexPoll
	codexBin, codexPoll = exe, 20*time.Millisecond
	t.Cleanup(func() { codexBin, codexPoll = oldBin, oldPoll })
	dir := t.TempDir()
	t.Setenv(fakeCodexEnv, dir)
	f := &fakeCodex{t: t, dir: dir, rollout: filepath.Join(dir, "rollout.jsonl"), listed: true}
	f.write(`{"type":"session_meta","payload":{"id":"thread-1"}}`)
	return f
}

// flag sets or clears a flag for the app-server (flagged).
func (f *fakeCodex) flag(name string, on bool) {
	f.t.Helper()
	path := filepath.Join(f.dir, name)
	err := os.Remove(path)
	if on {
		err = os.WriteFile(path, nil, 0o600)
	}
	if err != nil && (on || !errors.Is(err, os.ErrNotExist)) {
		f.t.Fatal(err)
	}
}

func (f *fakeCodex) registration() wire.Registration {
	return wire.Registration{ID: "thread-1", Title: "cx", Harness: wire.HarnessCodex,
		Handle: wire.Handle{CodexThread: "thread-1", CodexRollout: f.rollout}}
}

// discover is the host's listing: the session while it is listed.
func (f *fakeCodex) discover(context.Context) ([]wire.Registration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.listed {
		return nil, nil
	}
	return []wire.Registration{f.registration()}, nil
}

func (f *fakeCodex) setListed(v bool) {
	f.mu.Lock()
	f.listed = v
	f.mu.Unlock()
}

func (f *fakeCodex) write(lines ...string) {
	fh, err := os.OpenFile(f.rollout, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		f.t.Fatal(err)
	}
	defer fh.Close()
	for _, l := range lines {
		fmt.Fprintln(fh, l)
	}
}

func (f *fakeCodex) queue() []fakeItem {
	var q []fakeItem
	data, _ := os.ReadFile(filepath.Join(f.dir, "queue.json"))
	json.Unmarshal(data, &q)
	return q
}

// setQueue replaces what is on the thread's queue.
func (f *fakeCodex) setQueue(q ...fakeItem) {
	data, _ := json.Marshal(q)
	if err := os.WriteFile(filepath.Join(f.dir, "queue.json"), data, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fakeCodex) calls() []string {
	data, _ := os.ReadFile(filepath.Join(f.dir, "calls"))
	return strings.Fields(string(data))
}

// waitQueued waits for the adapter to queue a message and returns it.
func (f *fakeCodex) waitQueued() fakeItem {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if q := f.queue(); len(q) > 0 {
			return q[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.t.Fatal("nothing was queued")
	return fakeItem{}
}

// startTurn takes the queued item off the queue and records the turn it starts, as Codex does once
// the thread is idle.
func (f *fakeCodex) startTurn(it fakeItem) {
	var kept []fakeItem
	for _, q := range f.queue() {
		if q.ID != it.ID {
			kept = append(kept, q)
		}
	}
	data, _ := json.Marshal(kept)
	if err := os.WriteFile(filepath.Join(f.dir, "queue.json"), data, 0o600); err != nil {
		f.t.Fatal(err)
	}
	f.write(taskStarted, it.userMessage())
}

const taskStarted = `{"type":"event_msg","payload":{"type":"task_started","turn_attribution":{"turn_trigger":"queue"}}}`

// userMessage is the rollout's record of a turn's input.
func (it fakeItem) userMessage() string {
	text, _ := json.Marshal(it.Text)
	return fmt.Sprintf(`{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","client_id":%q,"content":[{"type":"text","text":%s}]}}}`, it.ClientID, text)
}

func (f *fakeCodex) startCodex(t *testing.T) *harness {
	h := startWith(t, f.discover)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if h.listed(t, "cx") {
			return h
		}
		if time.Now().After(deadline) {
			t.Fatal("the discovered Codex session never reached the broker")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDeliversToACodexSession(t *testing.T) {
	f := newFakeCodex(t)
	h := f.startCodex(t)
	sent := make(chan wire.Message, 1)
	go func() {
		m, err := h.send("m1", "cx", "hello")
		if err != nil {
			t.Error(err)
		}
		sent <- m
	}()
	it := f.waitQueued()
	if it.ClientID != messageUUID("m1") {
		t.Errorf("clientUserMessageId = %q, want %q", it.ClientID, messageUUID("m1"))
	}
	if !strings.HasPrefix(it.Text, "[agent message from h1/sender · thread ") || !strings.HasSuffix(it.Text, "\nhello") || !sentNow.MatchString(it.Text) {
		t.Errorf("queued text = %q", it.Text)
	}
	f.startTurn(it)
	if m := <-sent; m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}
}

// deliverAged delivers m1, sent age ago, straight through the adapter to a thread mid-turn.
func (f *fakeCodex) deliverAged(age time.Duration) (result <-chan wire.State) {
	f.write(`{"type":"event_msg","payload":{"type":"task_started"}}`)
	cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
	ctx, cancel := context.WithCancel(context.Background())
	h := f.registration().Handle
	m := wire.Message{ID: "m1", Thread: "t1", FromHost: "h1", FromTitle: "sender", Text: "hold", Sent: time.Now().Add(-age)}
	done := make(chan struct{})
	ch := make(chan wire.State, 1)
	go func() {
		defer close(done)
		st, _ := cx.deliver(ctx, h, m, false, func() {}, nil, func() (wire.Handle, bool) { return h, true })
		ch <- st
	}()
	f.t.Cleanup(func() {
		cancel()
		<-done
	})
	return ch
}

// waitFor waits for ok to hold.
func (f *fakeCodex) waitFor(what string, ok func() bool) {
	f.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			f.t.Fatalf("%s; queue = %+v, calls = %v", what, f.queue(), f.calls())
		}
	}
}

func (f *fakeCodex) called(method string) int {
	n := 0
	for _, c := range f.calls() {
		if c == method {
			n++
		}
	}
	return n
}

func (f *fakeCodex) wantState(got <-chan wire.State, want wire.State) {
	f.t.Helper()
	select {
	case st := <-got:
		if st != want {
			f.t.Errorf("state = %s, want %s", st, want)
		}
	case <-time.After(10 * time.Second):
		f.t.Fatalf("the delivery never ended, want %s", want)
	}
}

func TestCodexMessageBehindATurnSaysItsAgeAsABound(t *testing.T) {
	f := newFakeCodex(t)
	f.deliverAged(10*time.Minute + 5*time.Second)
	if text := f.waitQueued().Text; !strings.Contains(text, " (over 10m ago)]\n") {
		t.Errorf("text = %q, want its age as a bound", text)
	}
}

func TestCodexMessageAgesWhileItWaits(t *testing.T) {
	f := newFakeCodex(t)
	got := f.deliverAged(59 * time.Second)
	f.waitFor("the queued text never got its age", func() bool {
		q := f.queue()
		return len(q) == 1 && strings.Contains(q[0].Text, " (over 1m ago)]\n")
	})
	it := f.queue()[0]
	if it.ClientID != messageUUID("m1") || !strings.HasSuffix(it.Text, "\nhold") {
		t.Errorf("rewritten item = %+v", it)
	}
	f.startTurn(it)
	f.wantState(got, wire.StateDelivered)
	if n := f.called("thread/queue/add"); n != 1 {
		t.Errorf("queued %d times, want once", n)
	}
	if n := f.called("thread/queue/update"); n != 1 {
		t.Errorf("rewrote %d times, want once", n)
	}
}

// Codex takes the item off its queue as the turn starts, which can be before the rollout shows it.
func TestCodexRewriteThatComesTooLateChangesNothing(t *testing.T) {
	f := newFakeCodex(t)
	// Long enough before the rewrite for a slow machine to queue the message and empty the queue.
	got := f.deliverAged(54 * time.Second)
	it := f.waitQueued()
	if err := os.WriteFile(filepath.Join(f.dir, "queue.json"), []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	f.waitFor("never tried a rewrite", func() bool { return f.called("thread/queue/update") > 0 })
	f.startTurn(it)
	f.wantState(got, wire.StateDelivered)
	if n := f.called("thread/queue/add"); n != 1 || len(f.queue()) != 0 {
		t.Errorf("queued %d times, queue = %+v, want once and empty", n, f.queue())
	}
}

func TestCodexRewritesDoubleUpToAnHourApart(t *testing.T) {
	sent := time.Date(2026, 12, 25, 1, 0, 0, 0, time.UTC)
	for _, c := range []struct{ age, next time.Duration }{
		{-10 * time.Minute, time.Minute},
		{0, time.Minute},
		{59 * time.Second, time.Minute},
		{time.Minute + time.Second, 2 * time.Minute},
		{2 * time.Minute, 4 * time.Minute},
		{4*time.Minute + 30*time.Second, 8 * time.Minute},
		{64 * time.Minute, 124 * time.Minute},
		{26 * time.Hour, 27 * time.Hour},
	} {
		if got := nextRewrite(sent, sent.Add(c.age)).Sub(sent); got != c.next {
			t.Errorf("after an age of %s, next at %s, want %s", c.age, got, c.next)
		}
	}
}

func TestCodexSessionCanSend(t *testing.T) {
	f := newFakeCodex(t)
	h := f.startCodex(t)
	m, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m1", From: wire.Identity{idVar: "thread-1"}, To: "recv", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if m.FromTitle != "cx" {
		t.Errorf("from = %s, want the discovered session", m.FromTitle)
	}
}

func TestCodexMessageAlreadyQueuedIsntQueuedAgain(t *testing.T) {
	f := newFakeCodex(t)
	// An earlier daemon queued it and stopped before Codex took it.
	prior := fakeItem{ID: "q1", ClientID: messageUUID("m1"), Text: "earlier"}
	data, _ := json.Marshal([]fakeItem{prior})
	if err := os.WriteFile(filepath.Join(f.dir, "queue.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	h := f.startCodex(t)
	go h.send("m1", "cx", "hello")
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(strings.Join(f.calls(), " "), "thread/queue/list") {
		if time.Now().After(deadline) {
			t.Fatal("the adapter never looked at the queue")
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.waitFor("never refreshed the queued text", func() bool {
		q := f.queue()
		return len(q) == 1 && q[0].ClientID == prior.ClientID && strings.HasSuffix(q[0].Text, "\nhello")
	})
	f.startTurn(prior)
	h.waitState(t, "m1", wire.StateDelivered)
	for _, c := range f.calls() {
		if c == "thread/queue/add" {
			t.Fatal("queued the message a second time")
		}
	}
}

func TestCodexMessageAlreadyDeliveredIsntQueued(t *testing.T) {
	f := newFakeCodex(t)
	f.startTurn(fakeItem{ClientID: messageUUID("m1"), Text: "earlier"})
	h := f.startCodex(t)
	m, err := h.send("m1", "cx", "hello")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}
	if calls := f.calls(); len(calls) != 0 {
		t.Errorf("called Codex: %v", calls)
	}
}

func TestEndedCodexSessionTakesItsMessageBack(t *testing.T) {
	shortSettle(t)
	old := syncEvery
	syncEvery = 50 * time.Millisecond
	t.Cleanup(func() { syncEvery = old })
	f := newFakeCodex(t)
	h := f.startCodex(t)
	go h.send("m1", "cx", "hello")
	f.waitQueued()
	f.setListed(false)
	got := h.waitState(t, "m1", wire.StateFailed)
	if got.Reason != "the session has ended" {
		t.Errorf("reason = %q", got.Reason)
	}
	if q := f.queue(); len(q) != 0 {
		t.Errorf("still queued at Codex: %+v", q)
	}
}

func TestCodexStatusFollowsTheRollout(t *testing.T) {
	f := newFakeCodex(t)
	c := &codex{}
	h := wire.Handle{CodexThread: "thread-1", CodexRollout: f.rollout}
	if st := c.status(h); st != wire.StatusIdle {
		t.Errorf("before any turn: %s, want idle", st)
	}
	f.write(`{"type":"event_msg","payload":{"type":"task_started"}}`)
	if st := c.status(h); st != wire.StatusBusy {
		t.Errorf("mid-turn: %s, want busy", st)
	}
	f.write(`{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"done"}}`)
	if st := c.status(h); st != wire.StatusIdle {
		t.Errorf("after the turn: %s, want idle", st)
	}
	f.write(`{"type":"event_msg","payload":{"type":"task_started"}}`, `{"type":"event_msg","payload":{"type":"turn_aborted"}}`)
	if st := c.status(h); st != wire.StatusIdle {
		t.Errorf("after an interrupted turn: %s, want idle", st)
	}
	if st := c.status(wire.Handle{CodexThread: "t", CodexRollout: filepath.Join(f.dir, "none.jsonl")}); st != wire.StatusIdle {
		t.Errorf("no rollout yet: %s, want idle", st)
	}
}

func TestCodexClientIDIsAStableUUID(t *testing.T) {
	a, b := messageUUID("m1"), messageUUID("m1")
	if a != b {
		t.Fatalf("%s != %s", a, b)
	}
	if messageUUID("m2") == a {
		t.Fatal("two messages share a client ID")
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(a) {
		t.Fatalf("%s isn't a version 8 UUID", a)
	}
}

func TestCodexNeedsItsThread(t *testing.T) {
	err := validRegistration(wire.Registration{ID: "x", Title: "t", Harness: wire.HarnessCodex})
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Fatalf("err = %v, want bad_request", err)
	}
}
