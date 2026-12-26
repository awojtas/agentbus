package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// openCode registers an OpenCode session held by this test's process and returns its ID.
func (h *harness) openCode(t *testing.T, id, title string) string {
	t.Helper()
	h.register(t, wire.Registration{ID: id, Title: title, Harness: wire.HarnessOpenCode,
		Handle: wire.Handle{OpenCodeSession: id, PID: os.Getpid()}})
	h.waitListed(t, title)
	return id
}

// post calls a local API route directly, decoding a 200 answer into out, and returns the status.
func (h *harness) post(t *testing.T, ctx context.Context, route string, in, out any) int {
	t.Helper()
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.base+route, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(wire.ProtocolHeader, wire.ProtocolVersion)
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0
		}
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK && out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode
}

// next polls as the plugin in this test's process does, with idle the sessions it says are idle.
func (h *harness) next(t *testing.T, idle ...string) (wire.Delivery, bool) {
	t.Helper()
	var d wire.Delivery
	st := h.post(t, context.Background(), "/v1/deliveries/next", wire.DeliveryPoll{PID: os.Getpid(), Idle: idle}, &d)
	switch st {
	case http.StatusOK:
		return d, true
	case http.StatusNoContent:
		return d, false
	}
	t.Fatalf("next: status %d", st)
	return d, false
}

func (h *harness) result(t *testing.T, r wire.DeliveryResult) {
	t.Helper()
	if st := h.post(t, context.Background(), "/v1/deliveries/result", r, nil); st != http.StatusNoContent {
		t.Fatalf("result: status %d", st)
	}
}

// status is the session's status as the broker lists it.
func (h *harness) status(t *testing.T, id string) wire.SessionStatus {
	t.Helper()
	sessions, err := h.store.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if s.ID == id {
			return s.Status
		}
	}
	return ""
}

func shortPolls(t *testing.T) {
	old, oldWait := openCodePollWait, openCodeResultWait
	openCodePollWait, openCodeResultWait = 300*time.Millisecond, 500*time.Millisecond
	t.Cleanup(func() { openCodePollWait, openCodeResultWait = old, oldWait })
}

// sendAsync sends from s1 and returns the answer on a channel.
func (h *harness) sendAsync(t *testing.T, id, to, text string) <-chan wire.Message {
	t.Helper()
	out := make(chan wire.Message, 1)
	go func() {
		m, err := h.send(id, to, text)
		if err != nil {
			t.Errorf("send: %v", err)
		}
		out <- m
	}()
	return out
}

// nextWithin polls until a delivery comes or the deadline passes.
func (h *harness) nextWithin(t *testing.T, d time.Duration, idle ...string) (wire.Delivery, bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if got, ok := h.next(t, idle...); ok {
			return got, true
		}
	}
	return wire.Delivery{}, false
}

func TestDeliversToAnIdleOpenCodeSession(t *testing.T) {
	shortPolls(t)
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hello")

	d, ok := h.nextWithin(t, 5*time.Second, sid)
	if !ok {
		t.Fatal("no delivery")
	}
	if d.ID != "m1" || d.Session != sid {
		t.Fatalf("delivery = %+v", d)
	}
	select {
	case m := <-sent:
		t.Fatalf("send answered %s before the plugin reported a result", m.State)
	case <-time.After(50 * time.Millisecond):
	}
	for _, want := range []string{"[agent message from h1/sender · thread ", "· reply: agentbus reply ", "hello"} {
		if !strings.Contains(d.Text, want) {
			t.Errorf("text lacks %q:\n%s", want, d.Text)
		}
	}
	if !sentNow.MatchString(d.Text) {
		t.Errorf("the header doesn't end with when it was sent alone:\n%s", d.Text)
	}
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateDelivered})
	if m := <-sent; m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}
}

// The age is the one when a poll takes the message, not when it was first offered.
func TestOpenCodeMessageAgesWhileItWaits(t *testing.T) {
	o := newOpenCode(func() {}, func(string) {}, func(string) {})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	const wait = 100 * time.Millisecond
	go func() {
		defer close(done)
		o.deliver(ctx, wire.Handle{OpenCodeSession: "ses_a"}, wire.Message{ID: "m1", Thread: "t1", Text: "hold",
			Sent: time.Now().Add(-10*time.Minute + wait)}, nil, func() bool { return true })
	}()
	defer func() { cancel(); <-done }()
	time.Sleep(2 * wait)
	d, ok := o.next(ctx, wire.DeliveryPoll{PID: os.Getpid(), Idle: []string{"ses_a"}})
	if !ok || !strings.Contains(d.Text, " (10m ago)]\n") {
		t.Errorf("delivery = %+v, want one sent 10m ago", d)
	}
}

func TestBusyOpenCodeSessionIsntHandedAMessage(t *testing.T) {
	shortPolls(t)
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hi")
	// A poll that doesn't list the session as idle gets nothing, and the session is listed busy.
	if d, ok := h.nextWithin(t, time.Second); ok {
		t.Fatalf("handed %+v to a busy session", d)
	}
	deadline := time.Now().Add(5 * time.Second)
	for h.status(t, sid) != wire.StatusBusy {
		if time.Now().After(deadline) {
			t.Fatalf("listed %s, want busy", h.status(t, sid))
		}
		time.Sleep(10 * time.Millisecond)
	}
	d, ok := h.nextWithin(t, 5*time.Second, sid)
	if !ok || d.ID != "m1" {
		t.Fatalf("delivery = %+v, %v", d, ok)
	}
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateDelivered})
	<-sent
}

func TestOneOpenCodePollerGetsEachMessage(t *testing.T) {
	shortPolls(t)
	openCodeResultWait = 10 * time.Second
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hi")

	var mu sync.Mutex
	var got []wire.Delivery
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if d, ok := h.next(t, sid); ok {
					mu.Lock()
					got = append(got, d)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if len(got) != 1 {
		t.Fatalf("handed out %d times: %+v", len(got), got)
	}
	h.result(t, wire.DeliveryResult{ID: got[0].ID, State: wire.StateDelivered})
	<-sent
}

func TestOpenCodeMessageHandedBackIsOfferedAgain(t *testing.T) {
	shortPolls(t)
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hi")
	d, ok := h.nextWithin(t, 5*time.Second, sid)
	if !ok {
		t.Fatal("no delivery")
	}
	// The session turned busy between the poll and the prompt.
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateQueued})
	again, ok := h.nextWithin(t, 5*time.Second, sid)
	if !ok || again.ID != "m1" {
		t.Fatalf("second delivery = %+v, %v", again, ok)
	}
	h.result(t, wire.DeliveryResult{ID: d.ID, State: wire.StateFailed, Reason: "promptAsync: boom"})
	if m := <-sent; m.State != wire.StateFailed || m.Reason != "promptAsync: boom" {
		t.Fatalf("state = %s (%s), want failed with the plugin's reason", m.State, m.Reason)
	}
}

func TestUnconfirmedOpenCodeDelivery(t *testing.T) {
	shortPolls(t)
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hi")
	if _, ok := h.nextWithin(t, 5*time.Second, sid); !ok {
		t.Fatal("no delivery")
	}
	// The plugin never reports.
	if m := <-sent; m.State != wire.StateUnconfirmed {
		t.Fatalf("state = %s, want unconfirmed", m.State)
	}
}

func TestRestartAfterAPollTookAMessageDeliversOnce(t *testing.T) {
	shortPolls(t)
	openCodeResultWait = time.Minute
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hi")
	if d, ok := h.nextWithin(t, 5*time.Second, sid); !ok || d.ID != "m1" {
		t.Fatalf("delivery = %+v, %v", d, ok)
	}
	h.stop()
	if st, reason := h.state(t, "m1"); st != wire.StateUnconfirmed {
		t.Fatalf("state between daemons = %s (%s), want unconfirmed", st, reason)
	}
	<-sent

	h.restart()
	h.waitListed(t, "oc")
	sent = h.sendAsync(t, "m2", "oc", "again")
	if d, ok := h.nextWithin(t, 5*time.Second, sid); !ok || d.ID != "m2" {
		t.Fatalf("delivery after the restart = %+v, %v, want m2", d, ok)
	}
	h.result(t, wire.DeliveryResult{ID: "m2", State: wire.StateDelivered})
	<-sent
}

// A message left queued for the next daemon was handed to no poll, even one asking as this one stops.
func TestStoppingOpenCodeDeliveryIsHandedOutOrQueued(t *testing.T) {
	for range 3000 {
		o := newOpenCode(func() {}, func(string) {}, func(string) {})
		ctx, stop := context.WithCancel(context.Background())
		pollCtx, endPoll := context.WithCancel(context.Background())
		handed := make(chan bool, 1)
		go func() {
			_, ok := o.next(pollCtx, wire.DeliveryPoll{PID: 1, Idle: []string{"ses"}})
			handed <- ok
		}()
		go stop()
		st, _ := o.deliver(ctx, wire.Handle{OpenCodeSession: "ses"}, wire.Message{ID: "m1"}, nil, func() bool { return true })
		endPoll()
		if ok := <-handed; ok != (st == wire.StateUnconfirmed) {
			t.Fatalf("handed out = %t, but the delivery ended %s", ok, st)
		}
	}
}

func TestEndedOpenCodeSessionFailsItsMessage(t *testing.T) {
	shortPolls(t)
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	sent := h.sendAsync(t, "m1", "oc", "hi")
	time.Sleep(100 * time.Millisecond)
	if err := h.cl.Unregister(context.Background(), sid); err != nil {
		t.Fatal(err)
	}
	if m := <-sent; m.State != wire.StateFailed {
		t.Fatalf("state = %s, want failed", m.State)
	}
}

func TestOpenCodeSessionCanSend(t *testing.T) {
	h := start(t)
	h.openCode(t, "ses_a", "oc")
	_, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m1", From: wire.Identity{idVar: "ses_a"}, To: "sender", Text: "hi"})
	var we *wire.Error
	// The recipient is HarnessOther, which can't be delivered to; what matters is the sender resolved.
	if err != nil && errors.As(err, &we) && we.Code == wire.ErrUnknownSender {
		t.Fatalf("send = %v", err)
	}
}

func TestOpenCodeSessionWithoutItsIDFails(t *testing.T) {
	h := start(t)
	h.register(t, wire.Registration{ID: "x", Title: "oc", Harness: wire.HarnessOpenCode})
	h.waitListed(t, "oc")
	m, err := h.send("m1", "oc", "hi")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateFailed || !strings.Contains(m.Reason, "no OpenCode session ID") {
		t.Fatalf("state = %s (%s), want failed", m.State, m.Reason)
	}
}

func TestDeliveryPollIsBounded(t *testing.T) {
	h := start(t)
	idle := make([]string, maxPolled+1)
	for i := range idle {
		idle[i] = "s"
	}
	if st := h.post(t, context.Background(), "/v1/deliveries/next", wire.DeliveryPoll{PID: os.Getpid(), Idle: idle}, nil); st != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", st)
	}
}

// On Windows the daemon also serves loopback, for the OpenCode plugin, behind endpoint.json's token.
func TestLoopbackServedOnWindows(t *testing.T) {
	h := start(t)
	data, err := os.ReadFile(filepath.Join(h.dir, "endpoint.json"))
	if runtime.GOOS != "windows" {
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("endpoint.json on %s: %v", runtime.GOOS, err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	var ep struct{ URL, Token string }
	if err := json.Unmarshal(data, &ep); err != nil {
		t.Fatal(err)
	}
	get := func(token string) int {
		req, _ := http.NewRequest(http.MethodGet, ep.URL+"/v1/config", nil)
		req.Header.Set(wire.ProtocolHeader, wire.ProtocolVersion)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if st := get(ep.Token); st != http.StatusOK {
		t.Errorf("with the token: %d", st)
	}
	if st := get("wrong"); st != http.StatusUnauthorized {
		t.Errorf("with a wrong token: %d", st)
	}
}

func refusedAs(err error, code wire.ErrorCode) bool {
	var we *wire.Error
	return errors.As(err, &we) && we.Code == code
}

// OpenCode 2 gives a subagent's commands the subagent's own session ID, so a registration lists the
// subagents that speak for it.
func TestASubagentSpeaksForItsSession(t *testing.T) {
	h := start(t)
	reg := wire.Registration{ID: "ses_a", Title: "oc", Harness: wire.HarnessOpenCode,
		Handle: wire.Handle{OpenCodeSession: "ses_a", PID: os.Getpid()}, Subagents: []string{"ses_sub"}}
	h.register(t, reg)
	h.waitListed(t, "oc")
	sub := wire.Identity{idVar: "ses_sub"}

	m, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m1", From: sub, To: "recv", Text: "hello"})
	if err != nil || m.From != "ses_a" || m.FromTitle != "oc" {
		t.Fatalf("a subagent's send = %+v, %v; want it from ses_a", m, err)
	}
	if _, err := h.cl.Post(context.Background(), m.Thread, wire.PersonPostRequest{From: sub, Text: "hi"}); !refusedAs(err, wire.ErrNotPerson) {
		t.Errorf("a subagent posting as a person = %v, want %s", err, wire.ErrNotPerson)
	}
	sessions, err := h.cl.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if s.ID == "ses_sub" {
			t.Error("the subagent is listed")
		}
		if s.Speaks("ses_sub") != (s.ID == "ses_a") {
			t.Errorf("%s speaks for ses_sub: %v", s.ID, s.Speaks("ses_sub"))
		}
	}

	// Registering again without it ends that.
	reg.Subagents = nil
	h.register(t, reg)
	if _, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m2", From: sub, To: "recv", Text: "hello"}); !refusedAs(err, wire.ErrUnknownSender) {
		t.Errorf("a send from a subagent no longer listed = %v, want %s", err, wire.ErrUnknownSender)
	}

	for _, bad := range [][]string{{""}, {strings.Repeat("x", wire.MaxName+1)}, make([]string, wire.MaxSubagents+1)} {
		reg.Subagents = bad
		if _, err := h.cl.Register(context.Background(), reg); !refusedAs(err, wire.ErrBadRequest) {
			t.Errorf("registering %d subagents = %v, want %s", len(bad), err, wire.ErrBadRequest)
		}
	}
}
