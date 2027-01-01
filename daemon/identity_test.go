package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// socketSession is the harness's Claude Code session as one that goes by its socket's path.
func (h *harness) socketSession(title string, pid int) wire.Registration {
	return wire.Registration{ID: h.claude.sock, Title: title, Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: h.claude.sock, ClaudeToken: "tok", PID: pid}}
}

func (h *harness) sendAs(from string, r wire.SendRequest) (wire.Message, error) {
	r.From, r.Text = wire.Identity{idVar: from}, "text of "+r.ID
	return h.cl.Send(context.Background(), r)
}

// queue leaves a message from s1 waiting at the broker, whether or not the daemon runs.
func (h *harness) queue(t *testing.T, id, to string) {
	t.Helper()
	// The broker holds the send until the message is delivered. Giving up on it before the message is
	// stored, as on a slow disk, would lose the message.
	ctx, cancel := context.WithCancel(context.Background())
	sent := make(chan error, 1)
	go func() {
		_, err := h.bus.Send(ctx, wire.Post{ID: id, From: "s1", To: to, Kind: wire.KindMessage, Text: "text of " + id})
		sent <- err
	}()
	defer func() { cancel(); <-sent }()
	for deadline := time.Now().Add(10 * time.Second); !h.listedIn(t, "s1", id); time.Sleep(10 * time.Millisecond) {
		select {
		case err := <-sent:
			sent <- err
			if err != nil {
				t.Fatalf("sending %s: %v", id, err)
			}
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never reached the broker", id)
		}
	}
}

// editRegistry changes the stopped daemon's record of session id.
func (h *harness) editRegistry(t *testing.T, id string, edit func(map[string]any)) {
	t.Helper()
	path := filepath.Join(h.dir, "registry.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var list []map[string]any
	if err := json.Unmarshal(data, &list); err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(list, func(e map[string]any) bool { return e["id"] == id })
	if i < 0 {
		t.Fatalf("%s isn't in the registry: %s", id, data)
	}
	edit(list[i])
	if data, err = json.Marshal(list); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func wantCode(t *testing.T, err error, code wire.ErrorCode) {
	t.Helper()
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != code {
		t.Fatalf("err = %v, want %s", err, code)
	}
}

// gotText waits for the Claude Code session's next message and checks it is id's.
func (h *harness) gotText(t *testing.T, id string) {
	t.Helper()
	select {
	case lines := <-h.claude.got:
		if len(lines) != 2 || lines[1]["msg_id"] != messageUUID(id) {
			t.Fatalf("the session got %v, want %s", lines, id)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("the session never got %s", id)
	}
}

func (h *harness) gotNothing(t *testing.T) {
	t.Helper()
	select {
	case lines := <-h.claude.got:
		t.Fatalf("the session got %v", lines)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestASessionReusingASocketPathInheritsNothing(t *testing.T) {
	// reuse ends the session "old" and starts "new", another process with the same socket path.
	check := func(t *testing.T, reuse func(h *harness, end func())) {
		h := start(t)
		pid, end := liveProcess(t)
		mine := h.claude.record
		h.claude.record = filepath.Join(filepath.Dir(mine), strconv.Itoa(pid)+".json")
		h.claude.setStatus("idle")
		h.register(t, h.socketSession("old", pid))
		h.waitListed(t, "old")
		asked, err := h.sendAs("s1", wire.SendRequest{ID: "m1", To: "old"})
		if err != nil || asked.State != wire.StateDelivered {
			t.Fatalf("send = %+v, %v", asked, err)
		}
		h.gotText(t, "m1")
		h.claude.setStatus("busy")
		h.queue(t, "m2", "old")
		h.claude.record = mine
		h.claude.setStatus("busy")
		reuse(h, end)
		h.register(t, h.socketSession("new", os.Getpid()))
		h.waitListed(t, "new")
		h.claude.setStatus("idle")

		h.waitState(t, "m2", wire.StateFailed)
		_, err = h.sendAs("s1", wire.SendRequest{ID: "m3", Thread: asked.Thread})
		wantCode(t, err, wire.ErrEnded)
		_, err = h.sendAs(h.claude.sock, wire.SendRequest{ID: "m4", Thread: asked.Thread})
		wantCode(t, err, wire.ErrUnknownThread)
		in, err := h.cl.Inbox(context.Background(), wire.InboxRequest{From: wire.Identity{idVar: h.claude.sock}})
		if err != nil || len(in) != 0 {
			t.Fatalf("the new session's inbox = %+v, %v; want none of the old one's", in, err)
		}
		h.gotNothing(t)
		if m, err := h.sendAs("s1", wire.SendRequest{ID: "m5", To: "new"}); err != nil || m.State != wire.StateDelivered {
			t.Fatalf("send to the new session = %+v, %v", m, err)
		}
		h.gotText(t, "m5")
	}

	t.Run("while the daemon runs", func(t *testing.T) {
		check(t, func(h *harness, end func()) { end() })
	})
	t.Run("while the daemon is down", func(t *testing.T) {
		check(t, func(h *harness, end func()) {
			h.stop()
			end()
			// The new process has the old one's ID too, as after a reboot: only the start differs.
			h.editRegistry(t, h.claude.sock, func(e map[string]any) { e["handle"].(map[string]any)["pid"] = os.Getpid() })
			h.restart()
			_, err := h.sendAs(h.claude.sock, wire.SendRequest{ID: "early", To: "sender"})
			wantCode(t, err, wire.ErrUnknownSender)
		})
	})
}

func TestAProcessRegisteringAgainKeepsItsSession(t *testing.T) {
	h := start(t)
	h.register(t, h.socketSession("bob", os.Getpid()))
	h.waitListed(t, "bob")
	first, err := h.sendAs(h.claude.sock, wire.SendRequest{ID: "m1", To: "recv"})
	if err != nil {
		t.Fatal(err)
	}
	h.gotText(t, "m1")
	for i, again := range []func(){func() {}, func() { h.stop(); h.restart() }} {
		again()
		s, err := h.cl.Register(context.Background(), h.socketSession("bob", os.Getpid()))
		if err != nil || s.Title != "bob" || s.ID != h.claude.sock {
			t.Fatalf("registered again as %+v, %v", s, err)
		}
		id := "again" + strconv.Itoa(i)
		m, err := h.sendAs("r1", wire.SendRequest{ID: id, Thread: first.Thread})
		if err != nil || m.State != wire.StateDelivered || m.ToTitle != "bob" {
			t.Fatalf("a reply to it = %+v, %v", m, err)
		}
		h.gotText(t, id)
	}
}

// A session that registered with a daemon from before broker IDs keeps the one that daemon reported.
func TestASessionLiveAcrossTheUpgradeKeepsItsThreads(t *testing.T) {
	h := start(t)
	sock := h.claude.sock
	h.register(t, h.socketSession("bob", os.Getpid()))
	h.waitListed(t, "bob")
	h.stop()
	h.editRegistry(t, sock, func(e map[string]any) { delete(e, "broker"); delete(e, "start") })
	if err := h.bus.Sync(context.Background(), "h1", []wire.Report{
		{ID: "s1", Title: "sender", Harness: wire.HarnessOther, Status: wire.StatusIdle},
		{ID: "r1", Title: "recv", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: sock, Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	}); err != nil {
		t.Fatal(err)
	}
	h.queue(t, "m1", "bob")

	h.restart()
	h.gotText(t, "m1")
	thread := h.waitState(t, "m1", wire.StateDelivered).Thread
	for i, again := range []func(){func() {}, func() { h.register(t, h.socketSession("bob", os.Getpid())) }, func() { h.stop(); h.restart() }} {
		again()
		id := "again" + strconv.Itoa(i)
		if m, err := h.sendAs(sock, wire.SendRequest{ID: id, Thread: thread}); err != nil || m.ToTitle != "sender" || m.From != sock {
			t.Fatalf("its reply %d = %+v, %v", i, m, err)
		}
	}
	h.gotNothing(t)
}

func TestAHostGivenIDSurvivesItsProcess(t *testing.T) {
	h := start(t)
	pid, end := liveProcess(t)
	mine := h.claude.record
	h.claude.record = filepath.Join(filepath.Dir(mine), strconv.Itoa(pid)+".json")
	h.claude.setStatus("idle")
	r := h.socketSession("bob", pid)
	r.ID = "host-1"
	h.register(t, r)
	h.waitListedAs(t, "host-1", "bob")
	asked, err := h.sendAs("s1", wire.SendRequest{ID: "m1", To: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	h.gotText(t, "m1")
	end()
	r.Handle.PID = os.Getpid()
	h.register(t, r)
	h.waitListedAs(t, "host-1", "bob")
	if m, err := h.sendAs("s1", wire.SendRequest{ID: "m2", Thread: asked.Thread}); err != nil || m.To != "host-1" || m.State != wire.StateDelivered {
		t.Fatalf("a message on its thread after the restart = %+v, %v", m, err)
	}
	h.gotText(t, "m2")
}

func TestTheLocalAPIKeepsLocalIDs(t *testing.T) {
	h := start(t)
	ctx, sock := context.Background(), h.claude.sock
	// What an older daemon left at the broker for an earlier session with this path.
	h.stop()
	if err := h.bus.Sync(ctx, "h1", []wire.Report{{ID: sock, Title: "before", Harness: wire.HarnessClaude, Status: wire.StatusIdle}}); err != nil {
		t.Fatal(err)
	}
	h.restart()
	h.register(t, h.socketSession("bob", os.Getpid()))
	h.waitListed(t, "bob")

	atBroker, err := h.store.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var broker string
	for _, s := range atBroker {
		if s.Title == "bob" {
			broker = s.ID
		}
	}
	if broker == sock || !strings.HasPrefix(broker, "claude-") {
		t.Fatalf("the broker knows the session as %q", broker)
	}
	list, err := h.cl.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]string{}
	for _, s := range list {
		byID[s.ID] = s.Title
	}
	if byID[sock] != "bob" || byID[otherPrefix+sock] != "before" || len(byID) != len(list) {
		t.Fatalf("listed %v", byID)
	}

	m, err := h.sendAs(sock, wire.SendRequest{ID: "m1", To: "recv"})
	if err != nil || m.From != sock || m.To != "r1" {
		t.Fatalf("send = %+v, %v", m, err)
	}
	h.gotText(t, "m1")
	in, err := h.cl.Inbox(ctx, wire.InboxRequest{From: wire.Identity{idVar: sock}})
	if err != nil || len(in) != 1 || in[0].From != sock {
		t.Fatalf("inbox = %+v, %v", in, err)
	}
	for _, name := range []string{sock, broker, "bob"} {
		page, err := h.cl.Threads(ctx, name, "", 0)
		if err != nil || len(page.Threads) != 1 || page.Threads[0].A.ID != sock || page.Threads[0].Last.From != sock {
			t.Fatalf("threads of %s = %+v, %v", name, page, err)
		}
	}
	if page, err := h.cl.Threads(ctx, otherPrefix+sock, "", 0); err != nil || len(page.Threads) != 0 {
		t.Fatalf("threads of the earlier session = %+v, %v", page, err)
	}
	v, _, err := h.cl.Thread(ctx, m.Thread, 0, "")
	if err != nil || v.Thread.A.ID != sock || v.Messages[0].From != sock {
		t.Fatalf("thread = %+v, %v", v, err)
	}
	posted, err := h.cl.Post(ctx, m.Thread, wire.PersonPostRequest{ID: "p1", To: sock, Text: "hi"})
	if err != nil || len(posted) != 1 || posted[0].To != sock {
		t.Fatalf("post = %+v, %v", posted, err)
	}
	h.gotText(t, "p1")

	if err := h.cl.Mute(ctx, wire.MuteRequest{Session: sock, Muted: true}); err != nil {
		t.Fatal(err)
	}
	_, err = h.sendAs(sock, wire.SendRequest{ID: "m2", To: "recv"})
	wantCode(t, err, wire.ErrMuted)
}

func TestASocketSessionGetsItsFailureNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.register(t, h.socketSession("bob", os.Getpid()))
	h.waitListed(t, "bob")
	if m, err := h.sendAs(h.claude.sock, wire.SendRequest{ID: "m1", To: "alice"}); err != nil || m.State != wire.StateQueued {
		t.Fatalf("send = %+v, %v", m, err)
	}
	if err := h.cl.Unregister(context.Background(), alice); err != nil {
		t.Fatal(err)
	}
	h.gotText(t, noticePrefix+"m1")
}

func TestProcStart(t *testing.T) {
	pid, end := liveProcess(t)
	mine, other := procStart(os.Getpid()), procStart(pid)
	if mine == "" || other == "" || mine != procStart(os.Getpid()) {
		t.Fatalf("starts = %q, %q", mine, other)
	}
	end()
	s := session{Start: "earlier", Registration: wire.Registration{Handle: wire.Handle{PID: os.Getpid()}}}
	if !s.replaced() {
		t.Error("a process with another start isn't taken for another")
	}
	if s.Start = mine; s.replaced() {
		t.Error("a process is taken for another")
	}
}
