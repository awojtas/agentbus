// Package e2e proves a message crosses workstations and its reply comes back: one broker, and a
// daemon for each of two hosts, each delivering to a fake Claude Code session, all in one process
// and through the exported APIs only.
package e2e

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/daemon"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

const idVar = "AGENTBUS_E2E_SESSION"

// wait bounds anything the test waits for. A daemon looks again for an idle recipient every
// second, so this leaves room for a few looks.
const wait = 5 * time.Second

// workstation is one host's daemon and its one Claude Code session, as that session's CLI sees it.
type workstation struct {
	host    string
	cl      *client.Client
	session *fakeClaude
	// env is the session's environment, which the CLI reads its identity from.
	env []string
}

// startWorkstation starts a daemon for host, with a Claude Code session titled title registered
// with it. The daemon finds its directories in the environment as it starts, so each host gets
// its own, and the next host's are set only once this daemon is listening.
func startWorkstation(t *testing.T, bus *httptest.Server, host, title string) *workstation {
	t.Helper()
	rt := shortDir(t)
	t.Setenv("XDG_RUNTIME_DIR", rt)
	t.Setenv("LOCALAPPDATA", rt)
	claudeDir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", claudeDir)
	dir, err := local.Dir()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- daemon.Run(ctx, daemon.Config{
			Host:         host,
			IdentityVars: []string{idVar},
			Broker:       client.NewBroker(bus.Client(), bus.URL, ""),
			Log:          slog.New(slog.DiscardHandler),
		})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("%s's daemon: %v", host, err)
		}
	})

	var cl *client.Client
	deadline := time.Now().Add(wait)
	for {
		hc, base, err := local.Client(dir)
		if err == nil {
			cl = client.New(hc, base)
			break
		}
		select {
		case err := <-done:
			t.Fatalf("%s's daemon stopped: %v", host, err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s's daemon didn't start: %v", host, err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	w := &workstation{host: host, cl: cl, session: newFakeClaude(t, claudeDir), env: []string{idVar + "=" + title + "-id"}}
	if _, err := cl.Register(context.Background(), wire.Registration{
		ID: title + "-id", Title: title, Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: w.session.sock, ClaudeToken: title + "-token", PID: w.session.pid},
	}); err != nil {
		t.Fatalf("register %s: %v", title, err)
	}
	return w
}

// send is `agentbus send to text`, or with thread set, `agentbus reply thread text`, as the CLI
// makes the request. Like the CLI's, it returns once the message is delivered, or the broker stops
// waiting for it to be.
func (w *workstation) send(to, thread, text string) (wire.Message, error) {
	ctx := context.Background()
	cfg, err := w.cl.Config(ctx)
	if err != nil {
		return wire.Message{}, err
	}
	return w.cl.Send(ctx, wire.SendRequest{
		ID: rand.Text(), From: client.Identity(cfg.IdentityVars, w.env), To: to, Thread: thread,
		Kind: wire.KindMessage, Text: text,
	})
}

func (w *workstation) mustSend(t *testing.T, to, thread, text string) wire.Message {
	t.Helper()
	m, err := w.send(to, thread, text)
	if err != nil {
		t.Fatalf("send from %s: %v", w.host, err)
	}
	if m.State != wire.StateDelivered {
		t.Fatalf("send from %s: %s (%s), want delivered", w.host, m.State, m.Reason)
	}
	return m
}

func (w *workstation) inbox(t *testing.T) []wire.Message {
	t.Helper()
	ctx := context.Background()
	cfg, err := w.cl.Config(ctx)
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := w.cl.Inbox(ctx, wire.InboxRequest{From: client.Identity(cfg.IdentityVars, w.env)})
	if err != nil {
		t.Fatalf("inbox on %s: %v", w.host, err)
	}
	return msgs
}

// waitListed waits until the broker lists every title, from any host.
func waitListed(t *testing.T, w *workstation, titles ...string) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		sessions, err := w.cl.Sessions(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		missing := ""
		for _, title := range titles {
			found := false
			for _, s := range sessions {
				found = found || s.Title == title
			}
			if !found {
				missing = title
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the broker never listed %s: %+v", missing, sessions)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitDelivered waits until each of ids shows as delivered in w's inbox.
func waitDelivered(t *testing.T, w *workstation, ids ...string) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		msgs := w.inbox(t)
		state := map[string]wire.State{}
		for _, m := range msgs {
			state[m.ID] = m.State
		}
		pending := ""
		for _, id := range ids {
			if state[id] != wire.StateDelivered {
				pending = id
			}
		}
		if pending == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s's inbox never showed %s delivered: %+v", w.host, pending, msgs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// setUp starts the broker, then alice on h1 and bob on h2.
func setUp(t *testing.T) (alice, bob *workstation) {
	store, err := broker.Open(filepath.Join(t.TempDir(), "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	bus := httptest.NewServer(broker.NewServer(store).Handler())
	t.Cleanup(bus.Close)

	alice = startWorkstation(t, bus, "h1", "alice")
	bob = startWorkstation(t, bus, "h2", "bob")
	waitListed(t, alice, "alice", "bob")
	waitListed(t, bob, "alice", "bob")
	return alice, bob
}

// assertPrompt checks a prompt is the message, naming its thread and sender.
func assertPrompt(t *testing.T, p prompt, m wire.Message, from string) {
	t.Helper()
	for _, want := range []string{"thread " + m.Thread, "agent message from " + from, m.Text} {
		if !strings.Contains(p.content, want) {
			t.Errorf("prompt lacks %q:\n%s", want, p.content)
		}
	}
}

func TestMessageAndReplyCrossWorkstations(t *testing.T) {
	alice, bob := setUp(t)

	sent := alice.mustSend(t, "bob", "", "ping from h1")
	if sent.ToHost != "h2" || sent.FromHost != "h1" {
		t.Fatalf("sent %s → %s, want h1 → h2", sent.FromHost, sent.ToHost)
	}
	assertPrompt(t, bob.session.next(t), sent, "h1/alice")

	reply := bob.mustSend(t, "", sent.Thread, "pong from h2")
	if reply.Thread != sent.Thread || reply.ToHost != "h1" || reply.ToTitle != "alice" {
		t.Fatalf("reply went to %s/%s on thread %s, want h1/alice on %s", reply.ToHost, reply.ToTitle, reply.Thread, sent.Thread)
	}
	assertPrompt(t, alice.session.next(t), reply, "h2/bob")

	waitDelivered(t, alice, sent.ID, reply.ID)
	waitDelivered(t, bob, sent.ID, reply.ID)
	alice.session.none(t, 0)
	bob.session.none(t, 0)
}

// A Claude Code session's own ID is its socket's path, which holds only a process ID, so sessions on
// two workstations can have the same one.
func TestSessionsWithTheSameSocketPathOnTwoWorkstations(t *testing.T) {
	alice, bob := setUp(t)
	// One listener takes both sessions' messages, since they share a path on one machine.
	bob.session.sock = alice.session.sock
	bob.session.setStatus("idle")
	twins := map[string]*workstation{"twin1": alice, "twin2": bob}
	for title, w := range twins {
		s, err := w.cl.Register(context.Background(), wire.Registration{ID: alice.session.sock, Title: title, Harness: wire.HarnessClaude,
			Handle: wire.Handle{ClaudeSocket: alice.session.sock, ClaudeToken: title, PID: w.session.pid}})
		if err != nil || s.ID != alice.session.sock {
			t.Fatalf("register %s = %+v, %v", title, s, err)
		}
		w.env = []string{idVar + "=" + alice.session.sock}
	}
	waitListed(t, alice, "twin1", "twin2")

	sent := alice.mustSend(t, "twin2", "", "ping")
	if sent.FromTitle != "twin1" || sent.ToHost != "h2" {
		t.Fatalf("sent %s → %s/%s, want twin1 → h2/twin2", sent.FromTitle, sent.ToHost, sent.ToTitle)
	}
	assertPrompt(t, alice.session.next(t), sent, "h1/twin1")
	reply := bob.mustSend(t, "", sent.Thread, "pong")
	if reply.FromTitle != "twin2" || reply.ToHost != "h1" || reply.ToTitle != "twin1" {
		t.Fatalf("reply %s → %s/%s, want twin2 → h1/twin1", reply.FromTitle, reply.ToHost, reply.ToTitle)
	}
	assertPrompt(t, alice.session.next(t), reply, "h2/twin2")
	// Later reports don't take one for the other either.
	for title, w := range twins {
		if m := w.mustSend(t, map[string]string{"twin1": "twin2", "twin2": "twin1"}[title], "", "again from "+title); m.FromTitle != title {
			t.Fatalf("sent as %s, want %s", m.FromTitle, title)
		}
		alice.session.next(t)
	}
}

func TestWaitsForABusyRecipientOnAnotherWorkstation(t *testing.T) {
	alice, bob := setUp(t)
	bob.session.setStatus("busy")

	type result struct {
		m   wire.Message
		err error
	}
	sent := make(chan result, 1)
	go func() {
		m, err := alice.send("bob", "", "when you're free")
		sent <- result{m, err}
	}()
	// More than one of the daemon's looks for an idle recipient.
	bob.session.none(t, 1500*time.Millisecond)

	bob.session.setStatus("idle")
	p := bob.session.next(t)
	var r result
	select {
	case r = <-sent:
	case <-time.After(wait):
		t.Fatal("the send never returned")
	}
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.m.State != wire.StateDelivered {
		t.Fatalf("send: %s (%s), want delivered", r.m.State, r.m.Reason)
	}
	assertPrompt(t, p, r.m, "h1/alice")
	waitDelivered(t, alice, r.m.ID)
	bob.session.none(t, 1500*time.Millisecond)
}
