package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/wire"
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
		switch req.Method {
		case "thread/queue/list":
			result = map[string]any{"data": load()}
		case "thread/queue/add":
			q := load()
			item := fakeItem{ID: fmt.Sprintf("q%d", len(q)+1), ClientID: req.Params.ClientID, Text: req.Params.Input[0].Text}
			if err := save(append(q, item)); err != nil {
				return err
			}
			result = map[string]any{"queuedSubmission": item}
		case "thread/queue/delete":
			var kept []fakeItem
			for _, it := range load() {
				if it.ID != req.Params.Item {
					kept = append(kept, it)
				}
			}
			if err := save(kept); err != nil {
				return err
			}
		}
		enc.Encode(map[string]any{"id": *req.ID, "result": result})
	}
	return nil
}

// fakeCodex is a Codex session: its thread's queue, kept by the fake app-server, and its rollout,
// which the test writes as Codex would.
type fakeCodex struct {
	t       *testing.T
	dir     string
	rollout string
	mu      sync.Mutex
	listed  bool
	// parent is the session that launched it, if any.
	parent string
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

func (f *fakeCodex) registration() wire.Registration {
	return wire.Registration{ID: "thread-1", Title: "cx", Harness: wire.HarnessCodex, ParentID: f.parent,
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
	text, _ := json.Marshal(it.Text)
	f.write(
		`{"type":"event_msg","payload":{"type":"task_started","turn_attribution":{"turn_trigger":"queue"}}}`,
		fmt.Sprintf(`{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","client_id":%q,"content":[{"type":"text","text":%s}]}}}`, it.ClientID, text),
	)
}

func (f *fakeCodex) startCodex(t *testing.T) *harness {
	h := startWith(t, f.discover)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := h.store.Resolve(context.Background(), "cx"); err == nil {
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
	if it.ClientID != codexClientID("m1") {
		t.Errorf("clientUserMessageId = %q, want %q", it.ClientID, codexClientID("m1"))
	}
	if !strings.HasPrefix(it.Text, "[agent message from h1/sender · thread ") || !strings.HasSuffix(it.Text, "\nhello") {
		t.Errorf("queued text = %q", it.Text)
	}
	f.startTurn(it)
	if m := <-sent; m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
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
	prior := fakeItem{ID: "q1", ClientID: codexClientID("m1"), Text: "earlier"}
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
	f.startTurn(prior)
	waitState(t, h.store, "m1", wire.StateDelivered)
	for _, c := range f.calls() {
		if c == "thread/queue/add" {
			t.Fatal("queued the message a second time")
		}
	}
}

func TestCodexMessageAlreadyDeliveredIsntQueued(t *testing.T) {
	f := newFakeCodex(t)
	f.startTurn(fakeItem{ClientID: codexClientID("m1"), Text: "earlier"})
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
	old := syncEvery
	syncEvery = 50 * time.Millisecond
	t.Cleanup(func() { syncEvery = old })
	f := newFakeCodex(t)
	h := f.startCodex(t)
	go h.send("m1", "cx", "hello")
	f.waitQueued()
	f.setListed(false)
	got := waitState(t, h.store, "m1", wire.StateFailed)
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
	a, b := codexClientID("m1"), codexClientID("m1")
	if a != b {
		t.Fatalf("%s != %s", a, b)
	}
	if codexClientID("m2") == a {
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

func TestCodexChildReportsItsTurnsToItsParent(t *testing.T) {
	old := reportPoll
	reportPoll = 20 * time.Millisecond
	t.Cleanup(func() { reportPoll = old })
	f := newFakeCodex(t)
	f.parent = "s1"
	// A turn that ended before the daemon first saw the child is still reported.
	f.write(`{"type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Wrote the parser."}}`)
	h := f.startCodex(t)
	time.Sleep(20 * reportPoll)

	f.write(
		`{"type":"event_msg","payload":{"type":"task_started"}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t2","last_agent_message":"Done.\n===AGENTDECK_DONE=== status=ok summary=parser merged"}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t3","last_agent_message":null}}`,
	)
	var msgs []wire.Message
	deadline := time.Now().Add(5 * time.Second)
	for len(msgs) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("reports = %+v, want two", msgs)
		}
		time.Sleep(20 * time.Millisecond)
		all, err := h.store.Inbox(context.Background(), "s1", 10)
		if err != nil {
			t.Fatal(err)
		}
		msgs = all
	}
	if len(msgs) != 2 {
		t.Fatalf("reports = %+v, want two", msgs)
	}
	done, progress := msgs[0], msgs[1]
	if progress.Kind != wire.KindProgress || progress.Urgent || progress.State != wire.StateRecorded || progress.Text != "Wrote the parser." || progress.From != "thread-1" {
		t.Errorf("progress = %+v", progress)
	}
	if done.Kind != wire.KindCompletion || !done.Urgent || done.Text != "Done (ok): parser merged" || done.Thread != progress.Thread {
		t.Errorf("completion = %+v", done)
	}
	kids, err := h.store.Children(context.Background(), "s1")
	if err != nil || len(kids) != 1 || kids[0].LastCompletion == nil || kids[0].LastCompletion.ID != done.ID {
		t.Fatalf("children = %+v, %v", kids, err)
	}
}
