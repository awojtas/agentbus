package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/internal/opencode"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

// fakeDaemon answers the Local API with canned data and records what it was sent.
type fakeDaemon struct {
	mu      sync.Mutex
	headers []string
	sends   []wire.SendRequest
	regs    []wire.Registration
	inboxes []wire.InboxRequest
	// inbox, when set, replaces the canned inbox.
	inbox []wire.Message
	// sessions, when set, replaces the canned sessions.
	sessions []wire.Session
	// queue answers sends as queued, and noSessions then refuses to list sessions.
	queue, noSessions bool
}

var sent = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

// brokerStart is where the fake broker's history starts: 84 hours before sent.
var brokerStart = sent.Add(-84 * time.Hour)

func (d *fakeDaemon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.headers = append(d.headers, r.Header.Get(wire.ProtocolHeader))
	reply := func(code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	switch r.URL.Path {
	case "/v1/config":
		reply(200, wire.Config{Protocol: wire.ProtocolVersion, Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID", "CLAUDE_CODE_MESSAGING_SOCKET"}})
	case "/v1/sessions":
		if d.noSessions {
			reply(502, wire.Error{Code: wire.ErrInternal, Message: "the broker can't be reached"})
			return
		}
		reply(200, d.live())
	case "/v1/threads":
		reply(200, wire.ThreadPage{Threads: []wire.Thread{}, History: &wire.History{Since: brokerStart}})
	case "/v1/mute":
		reply(409, wire.Error{Code: wire.ErrAmbiguous, Message: `sessions on more than one host are "bob"`,
			Candidates: []wire.Session{{Host: "host1", Title: "bob"}, {Host: "host2", Title: "bob"}}})
	case "/v1/send":
		var req wire.SendRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.sends = append(d.sends, req)
		switch {
		case req.From["SPAMMY_SESSION_ID"] == "":
			reply(403, wire.Error{Code: wire.ErrUnknownSender, Message: "this session isn't registered"})
		case req.To == "bob":
			reply(409, wire.Error{Code: wire.ErrAmbiguous, Message: `more than one session is titled "bob"`,
				Candidates: []wire.Session{{Host: "host1", Title: "bob"},
					{Host: "host2", Title: "bob", Unheard: true, LastSeen: brokerStart}}})
		case req.To != "" && !slices.ContainsFunc(d.live(), func(s wire.Session) bool { return s.Title == req.To || s.Host+"/"+s.Title == req.To }):
			reply(404, wire.Error{Code: wire.ErrUnknownTo, Message: fmt.Sprintf("no session is %q", req.To)})
		case req.Thread == "orphan":
			reply(404, wire.Error{Code: wire.ErrUnknownTo, Message: `no session "s9"`})
		case req.Thread == "nope":
			reply(404, wire.Error{Code: wire.ErrUnknownThread, Message: "no thread nope"})
		case req.Thread == "capped":
			reply(409, wire.Error{Code: wire.ErrThreadTurns, Message: "thread capped has reached its limit of 50 messages"})
		default:
			th := req.Thread
			if th == "" {
				th = "t1"
			}
			m := wire.Message{ID: req.ID, Thread: th, To: req.To, Text: req.Text, State: wire.StateDelivered}
			if req.Role != "" {
				m.To, m.ToHost, m.ToTitle = "s2", "host2", "bob"
			}
			if req.Role == "sre" {
				m.Picked = 2
			}
			if d.queue {
				m.State, m.Sent = wire.StateQueued, sent
				m.To, m.ToHost, m.ToTitle = "s2", "host2", "bob"
			}
			reply(200, m)
		}
	case "/v1/withdraw":
		var req wire.WithdrawRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m := wire.Message{ID: req.ID, Thread: "t1", ToHost: "host2", ToTitle: "bob", State: wire.StateWithdrawn}
		switch {
		case req.From["SPAMMY_SESSION_ID"] == "":
			reply(403, wire.Error{Code: wire.ErrUnknownSender, Message: "this session isn't registered"})
			return
		case req.ID == "late":
			reply(409, wire.Error{Code: wire.ErrTooLate, Message: "too late to withdraw late: it has been delivered to host2/bob"})
			return
		case req.ID == "away":
			m.State, m.Withdrawing = wire.StateQueued, true
		}
		reply(200, m)
	case "/v1/inbox":
		var req wire.InboxRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.inboxes = append(d.inboxes, req)
		if d.inbox != nil {
			reply(200, d.inbox)
			return
		}
		reply(200, []wire.Message{{ID: "m1", Thread: "t1", FromHost: "host1", FromTitle: "alice", ToHost: "host2",
			ToTitle: "bob", Kind: wire.KindMessage, Text: "hello\nsecond line", State: wire.StateQueued, Sent: sent}})
	case "/v1/register":
		var req wire.Registration
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.regs = append(d.regs, req)
		reply(200, wire.Session{ID: req.ID, Host: "host1", Title: req.Title, Group: req.Group, Roles: req.Roles, Harness: req.Harness, Status: wire.StatusIdle})
	default:
		reply(404, wire.Error{Code: wire.ErrBadRequest, Message: "no route"})
	}
}

// live is the sessions the daemon lists: d.sessions, or the canned ones.
func (d *fakeDaemon) live() []wire.Session {
	if d.sessions != nil {
		return d.sessions
	}
	return []wire.Session{
		{ID: "spammy-1", Host: "host1", Title: "alice", Group: "agentbus", Roles: []string{"engineer"}, Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "s2", Host: "host2", Title: "bob", Group: "agentbus", Roles: []string{"ci-engineer", "sre"}, Harness: wire.HarnessCodex, Status: wire.StatusBusy},
		// Another host's session with the caller's ID isn't the caller.
		{ID: "spammy-1", Host: "host2", Title: "carol", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "s4", Host: "host2", Title: "dave", Harness: wire.HarnessClaude, Status: wire.StatusGone},
	}
}

// start points connect at a fresh fake daemon.
func start(t *testing.T) *fakeDaemon {
	t.Helper()
	d := &fakeDaemon{}
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	return d
}

func setConnect(t *testing.T, f func() (*http.Client, string, error)) {
	old := connect
	connect = f
	t.Cleanup(func() { connect = old })
}

var env = []string{"SPAMMY_SESSION_ID=spammy-1", "CLAUDE_CODE_MESSAGING_SOCKET=/tmp/cc.sock", "CLAUDE_CODE_MESSAGING_TOKEN=tok"}

type result struct {
	code           int
	stdout, stderr string
}

func runCLI(stdin string, env []string, args ...string) result {
	var out, errb bytes.Buffer
	code := run(args, env, strings.NewReader(stdin), &out, &errb)
	return result{code, out.String(), errb.String()}
}

func TestInboxSaysWhyAMessageFailed(t *testing.T) {
	d := start(t)
	d.inbox = []wire.Message{{ID: "m1", Thread: "t1", FromHost: "host1", FromTitle: "alice", ToHost: "host2", ToTitle: "bob",
		Text: "hello", State: wire.StateFailed, Reason: "the session\thas\nended", Sent: sent}}
	// The reason stays on the message's own line and in its own column.
	want := "t1  " + sent.Local().Format("2006-01-02 15:04") + "  host1/alice → host2/bob  failed: the session has ended  hello\n"
	if r := runCLI("", env, "inbox"); r.code != 0 || r.stdout != want {
		t.Fatalf("inbox = %d %q, want %q", r.code, r.stdout, want)
	}
}

func TestListShowsWhatASessionIsWorkingOn(t *testing.T) {
	d := start(t)
	d.sessions = []wire.Session{
		{ID: "spammy-1", Host: "host1", Title: "alice", Group: "app", Harness: wire.HarnessClaude, Status: wire.StatusIdle, Purpose: "invoice export"},
		{ID: "s2", Host: "host2", Title: "bob", Harness: wire.HarnessCodex, Status: wire.StatusIdle, Purpose: "login bug"},
	}
	want := "host1/alice  claude  idle  app    (you)  invoice export\n" +
		"host2/bob    codex   idle                login bug\n"
	if r := runCLI("", env, "list"); r.code != 0 || r.stdout != want {
		t.Fatalf("list = %d %q, want %q", r.code, r.stdout, want)
	}
	if r := runCLI("", env, "list", "--json"); !strings.Contains(r.stdout, `"purpose": "login bug"`) && !strings.Contains(r.stdout, `"purpose":"login bug"`) {
		t.Fatalf("list --json = %q", r.stdout)
	}
	if r := runCLI("", env, "register", "--harness", "claude", "--title", "alice", "--purpose", "invoice export"); r.code != 0 || d.regs[0].Purpose != "invoice export" {
		t.Fatalf("register = %d %q; daemon got %+v", r.code, r.stderr, d.regs)
	}
	if r := runCLI("", env, "register", "--help"); !strings.Contains(r.stderr+r.stdout, "-purpose") {
		t.Fatalf("register --help leaves out --purpose: %q", r.stderr)
	}
}

func TestListMarksAWorkstationThatStoppedReporting(t *testing.T) {
	d := start(t)
	d.sessions = []wire.Session{
		{ID: "s2", Host: "host2", Title: "bob", Harness: wire.HarnessCodex, Status: wire.StatusIdle, LastSeen: sent, Unheard: true},
		// Its time alone says nothing: only the broker can compare it with the broker's clock.
		{ID: "s3", Host: "host3", Title: "eve", Harness: wire.HarnessCodex, Status: wire.StatusIdle, LastSeen: sent},
	}
	want := "host2/bob  codex  idle, not heard from since " + sent.Local().Format("2006-01-02 15:04") + "\n" +
		"host3/eve  codex  idle\n"
	if r := runCLI("", env, "list"); r.code != 0 || r.stdout != want {
		t.Fatalf("list = %d %q, want %q", r.code, r.stdout, want)
	}
	r := runCLI("", env, "list", "--json")
	var ss []wire.Session
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &ss) != nil || len(ss) != 2 || ss[0].Status != wire.StatusIdle || !ss[0].Unheard || ss[1].Unheard {
		t.Fatalf("list --json = %d %q", r.code, r.stdout)
	}
}

func TestListMarksASessionStoppedOnAPerson(t *testing.T) {
	d := start(t)
	d.sessions = []wire.Session{
		{ID: "s2", Host: "host2", Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusBusy, Waiting: true},
		{ID: "s3", Host: "host3", Title: "eve", Harness: wire.HarnessClaude, Status: wire.StatusBusy},
		{ID: "s4", Host: "host4", Title: "kim", Harness: wire.HarnessClaude, Status: wire.StatusBusy, Waiting: true, Muted: true, LastSeen: sent, Unheard: true},
	}
	want := "host2/bob  claude  busy, waiting on a person\n" +
		"host3/eve  claude  busy\n" +
		"host4/kim  claude  busy, waiting on a person, muted, not heard from since " + sent.Local().Format("2006-01-02 15:04") + "\n"
	if r := runCLI("", env, "list"); r.code != 0 || r.stdout != want {
		t.Fatalf("list = %d %q, want %q", r.code, r.stdout, want)
	}
}

func TestListMarksAMutedSession(t *testing.T) {
	d := start(t)
	d.sessions = []wire.Session{
		{ID: "spammy-1", Host: "host1", Title: "alice", Group: "app", Harness: wire.HarnessClaude, Status: wire.StatusIdle, Muted: true},
		{ID: "s2", Host: "host2", Title: "bob", Harness: wire.HarnessCodex, Status: wire.StatusIdle, LastSeen: sent, Unheard: true, Muted: true},
		{ID: "s3", Host: "host3", Title: "eve", Harness: wire.HarnessCodex, Status: wire.StatusBusy},
	}
	want := "host1/alice  claude  idle, muted  app    (you)\n" +
		"host2/bob    codex   idle, muted, not heard from since " + sent.Local().Format("2006-01-02 15:04") + "\n" +
		"host3/eve    codex   busy\n"
	if r := runCLI("", env, "list"); r.code != 0 || r.stdout != want {
		t.Fatalf("list = %d %q, want %q", r.code, r.stdout, want)
	}
}

func TestList(t *testing.T) {
	d := start(t)
	r := runCLI("", env, "list")
	want := "host1/alice  claude  idle  agentbus  engineer  (you)\n" +
		"host2/bob    codex   busy  agentbus  ci-engineer,sre\n" +
		"host2/carol  claude  idle\n"
	if r.code != 0 || r.stdout != want {
		t.Fatalf("list = %d %q %q, want %q", r.code, r.stdout, r.stderr, want)
	}
	for _, h := range d.headers {
		if h != wire.ProtocolVersion {
			t.Errorf("protocol header %q, want %q", h, wire.ProtocolVersion)
		}
	}

	r = runCLI("", env, "list", "--json")
	var ss []wire.Session
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &ss) != nil || len(ss) != 3 {
		t.Fatalf("list --json = %d %q", r.code, r.stdout)
	}

	// --all includes the sessions that have ended.
	if r = runCLI("", env, "list", "--all"); r.code != 0 || !strings.HasSuffix(r.stdout, "host2/dave   claude  gone\n") {
		t.Fatalf("list --all = %d %q", r.code, r.stdout)
	}

	// --role and --group keep the sessions that have them.
	if r = runCLI("", env, "list", "--role", "sre"); r.code != 0 || r.stdout != "host2/bob  codex  busy  agentbus  ci-engineer,sre\n" {
		t.Fatalf("list --role = %d %q", r.code, r.stdout)
	}
	if r = runCLI("", env, "list", "--group", "agentbus", "--role", "engineer"); r.code != 0 || !strings.HasPrefix(r.stdout, "host1/alice") ||
		strings.Count(r.stdout, "\n") != 1 {
		t.Fatalf("list --group --role = %d %q", r.code, r.stdout)
	}
	if r = runCLI("", env, "list", "--role", "qa"); r.code != 0 || r.stdout != "(No sessions)\n" {
		t.Fatalf("list --role nobody has = %d %q", r.code, r.stdout)
	}
}

func TestSendToARole(t *testing.T) {
	d := start(t)
	// A send by role names who it reached, since the sender didn't.
	r := runCLI("", env, "send", "--role", "ci-engineer", "--group", "agentbus", "hi")
	if r.code != 0 || !regexp.MustCompile(`^sent [0-9a-f]{32} · thread t1 · delivered · to host2/bob\n$`).MatchString(r.stdout) {
		t.Fatalf("send --role = %d %q %q", r.code, r.stdout, r.stderr)
	}
	if got := d.sends[0]; got.Role != "ci-engineer" || got.Group != "agentbus" || got.To != "" || got.Text != "hi" {
		t.Fatalf("daemon got %+v", got)
	}
	// A role more than one session has reaches the one the broker picked, and says it was picked.
	if r = runCLI("", env, "send", "--role", "sre", "hi"); r.code != 0 || !strings.HasSuffix(r.stdout, " · to host2/bob (picked from 2 by role)\n") {
		t.Fatalf("picked role = %d %q %q", r.code, r.stdout, r.stderr)
	}
	for _, args := range [][]string{
		{"send", "--role", "sre", "bob", "hi"},
		{"send", "--group", "agentbus", "bob", "hi"},
		{"send", "--role", "", "hi"},
		{"reply", "--role", "sre", "t1", "hi"},
	} {
		if r = runCLI("", env, args...); r.code != 2 {
			t.Errorf("%v = %d %q", args, r.code, r.stderr)
		}
	}
	if len(d.sends) != 2 {
		t.Fatalf("a usage error reached the daemon: %+v", d.sends[2:])
	}
}

var sentLine = regexp.MustCompile(`^sent ([0-9a-f]{32}) · thread (\S+) · delivered\n$`)

func TestSend(t *testing.T) {
	d := start(t)
	r := runCLI("", env, "send", "host2/bob", "hi there")
	m := sentLine.FindStringSubmatch(r.stdout)
	if r.code != 0 || m == nil || m[2] != "t1" {
		t.Fatalf("send = %d %q %q", r.code, r.stdout, r.stderr)
	}
	got := d.sends[0]
	if got.ID != m[1] || got.To != "host2/bob" || got.Text != "hi there" || got.Kind != wire.KindMessage ||
		got.From["SPAMMY_SESSION_ID"] != "spammy-1" || got.From["CLAUDE_CODE_MESSAGING_SOCKET"] != "/tmp/cc.sock" {
		t.Fatalf("daemon got %+v", got)
	}
	if _, ok := got.From["CLAUDE_CODE_MESSAGING_TOKEN"]; ok {
		t.Error("identity carries a variable the config didn't name")
	}

	// Stdin, with flags after the positionals.
	r = runCLI("from stdin\n", env, "send", "host2/bob", "-", "--json")
	var msg wire.Message
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &msg) != nil || msg.Text != "from stdin" {
		t.Fatalf("send - --json = %d %q %q", r.code, r.stdout, r.stderr)
	}
	if d.sends[0].ID == d.sends[1].ID {
		t.Error("two sends shared an ID")
	}

	// "--" lets text start with a dash.
	r = runCLI("", env, "send", "--", "host2/bob", "-5 degrees")
	if r.code != 0 || d.sends[2].Text != "-5 degrees" {
		t.Fatalf("send -- = %d %q, text %q", r.code, r.stderr, d.sends[2].Text)
	}
}

func TestQueuedSaysWhy(t *testing.T) {
	const again = ", so don't send it again; `agentbus withdraw ID` takes it back until then"
	bob := func(st wire.SessionStatus, waiting bool, seen time.Time) []wire.Session {
		return []wire.Session{
			// Another host's session with the recipient's title isn't the recipient.
			{ID: "other", Host: "host1", Title: "bob", Status: wire.StatusIdle, LastSeen: sent},
			{ID: "s2", Host: "host2", Title: "bob", Status: st, Waiting: waiting, LastSeen: seen},
		}
	}
	lost := sent.Add(-10 * time.Minute)
	unheard := "queued: host2/bob's workstation hasn't been heard from since " + lost.Local().Format("2006-01-02 15:04") +
		"; it's delivered once the agentbus daemon there is back and the session is idle" + again
	unknown := "queued: the broker holds it and delivers it when host2/bob is idle" + again
	for _, tc := range []struct {
		name     string
		sessions []wire.Session
		fails    bool
		why      string
	}{
		{"busy", bob(wire.StatusBusy, false, sent), false, "queued: host2/bob is busy; it's delivered when its turn ends" + again},
		{"waiting on a person", bob(wire.StatusBusy, true, sent), false,
			"queued: host2/bob is waiting on a person; it's delivered once they answer and its turn ends" + again},
		// One late report isn't an unreachable workstation.
		{"a report late", bob(wire.StatusBusy, false, sent.Add(-20*time.Second)), false, "queued: host2/bob is busy; it's delivered when its turn ends" + again},
		{"unreachable", bob(wire.StatusBusy, true, lost), false, unheard},
		{"unreachable, last seen idle", bob(wire.StatusIdle, false, lost), false, unheard},
		{"unheard since the send", []wire.Session{{ID: "s2", Host: "host2", Title: "bob", Status: wire.StatusBusy, Unheard: true, LastSeen: sent}}, false,
			strings.Replace(unheard, lost.Local().Format("2006-01-02 15:04"), sent.Local().Format("2006-01-02 15:04"), 1)},
		{"ended", bob(wire.StatusGone, false, lost), false,
			"queued: host2/bob has ended; no other session gets it, and a notice tells you when it fails" + again},
		{"listed idle", bob(wire.StatusIdle, false, sent), false, unknown},
		{"not listed", []wire.Session{}, false, unknown},
		{"status can't be read", nil, true, unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := start(t)
			d.queue, d.noSessions = true, tc.fails
			d.sessions = tc.sessions
			// The last line is all an agent that pipes to tail -1 reads.
			for _, s := range []struct {
				args []string
				last string
			}{
				{[]string{"send", "host2/bob", "hi"}, "t1 · queued"},
				{[]string{"send", "--role", "sre", "hi"}, "t1 · queued · to host2/bob (picked from 2 by role)"},
				{[]string{"reply", "t9", "ok"}, "t9 · queued"},
			} {
				// The recipient has to resolve even when the list the reason is read from lacks it.
				if s.args[1] == "host2/bob" && len(tc.sessions) == 0 {
					continue
				}
				r := runCLI("", env, s.args...)
				why, last, _ := strings.Cut(r.stdout, "\n")
				why = strings.Replace(why, d.sends[len(d.sends)-1].ID, "ID", 1)
				if r.code != 0 || r.stderr != "" || why != tc.why || last != "sent "+d.sends[len(d.sends)-1].ID+" · thread "+s.last+"\n" {
					t.Errorf("%v = %d %q %q, want %q above the sent line", s.args, r.code, r.stdout, r.stderr, tc.why)
				}
			}
			r := runCLI("", env, "reply", "t9", "ok", "--json")
			var m wire.Message
			if r.code != 0 || json.Unmarshal([]byte(r.stdout), &m) != nil || m.State != wire.StateQueued || m.Reason != "" {
				t.Errorf("reply --json = %d %q", r.code, r.stdout)
			}
		})
	}
}

func TestReply(t *testing.T) {
	d := start(t)
	r := runCLI("", env, "reply", "t9", "ok")
	if r.code != 0 || !strings.Contains(r.stdout, "· thread t9 · delivered") || d.sends[0].Thread != "t9" || d.sends[0].To != "" {
		t.Fatalf("reply = %d %q %q; sent %+v", r.code, r.stdout, r.stderr, d.sends)
	}
	r = runCLI("", env, "reply", "nope", "ok")
	if r.code != 1 || r.stderr != "no thread nope\n" {
		t.Fatalf("reply unknown = %d %q", r.code, r.stderr)
	}
	// The thread's other session is gone from the broker.
	r = runCLI("", env, "reply", "orphan", "ok")
	if r.code != 1 || r.stderr != "not sent: no session \"s9\"\n" {
		t.Fatalf("reply to no session = %d %q", r.code, r.stderr)
	}
	// A runaway-traffic refusal is shown as the broker words it.
	r = runCLI("", env, "reply", "capped", "ok")
	if r.code != 1 || r.stderr != "thread capped has reached its limit of 50 messages\n" {
		t.Fatalf("reply to a capped thread = %d %q", r.code, r.stderr)
	}
}

func TestRefusals(t *testing.T) {
	start(t)
	r := runCLI("", env, "send", "bob", "hi")
	want := "the matching live sessions:\n  host1/bob\n  host2/bob, not heard from since " +
		brokerStart.Local().Format("2006-01-02 15:04") + "\nnot sent: more than one session is titled \"bob\"\n"
	if r.code != 1 || r.stderr != want || r.stdout != "" {
		t.Fatalf("ambiguous = %d %q, want %q", r.code, r.stderr, want)
	}

	r = runCLI("", env, "send", "bob", "hi", "--json")
	var we wire.Error
	if r.code != 1 || json.Unmarshal([]byte(r.stderr), &we) != nil || we.Code != wire.ErrAmbiguous || len(we.Candidates) != 2 {
		t.Fatalf("ambiguous --json = %d %q", r.code, r.stderr)
	}

	// A command that sends nothing doesn't say so.
	r = runCLI("", nil, "mute", "--session", "bob")
	if want = "sessions on more than one host are \"bob\"\n  host1/bob\n  host2/bob\n"; r.code != 1 || r.stderr != want {
		t.Fatalf("mute = %d %q, want %q", r.code, r.stderr, want)
	}

	r = runCLI("", nil, "send", "alice", "hi")
	if r.code != 1 || r.stderr != "this session isn't registered\n" {
		t.Fatalf("unknown sender = %d %q", r.code, r.stderr)
	}
}

func TestInbox(t *testing.T) {
	d := start(t)
	r := runCLI("", env, "inbox", "--limit", "5")
	want := "t1  " + sent.Local().Format("2006-01-02 15:04") + "  host1/alice → host2/bob  queued, message m1  hello…\n"
	if r.code != 0 || r.stdout != want {
		t.Fatalf("inbox = %d %q, want %q", r.code, r.stdout, want)
	}
	if d.inboxes[0].Limit != 5 || d.inboxes[0].From["SPAMMY_SESSION_ID"] != "spammy-1" {
		t.Fatalf("daemon got %+v", d.inboxes[0])
	}
	r = runCLI("", env, "inbox", "--json")
	var ms []wire.Message
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &ms) != nil || len(ms) != 1 {
		t.Fatalf("inbox --json = %d %q", r.code, r.stdout)
	}
}

func TestRegister(t *testing.T) {
	d := start(t)
	old := getppid
	getppid = func() int { return 4242 }
	t.Cleanup(func() { getppid = old })

	r := runCLI("", env, "register", "--harness", "claude", "--title", "alice", "--group", "g", "--role", "engineer", "--role", "sre")
	if r.code != 0 || r.stdout != "registered host1/alice\n" {
		t.Fatalf("register = %d %q %q", r.code, r.stdout, r.stderr)
	}
	want := wire.Registration{ID: "spammy-1", Title: "alice", Group: "g", Roles: []string{"engineer", "sre"}, Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: "/tmp/cc.sock", ClaudeToken: "tok", PID: 4242}}
	if !reflect.DeepEqual(d.regs[0], want) {
		t.Fatalf("daemon got %+v, want %+v", d.regs[0], want)
	}

	// Explicit handle flags win over the environment; the ID falls back to the next identity
	// variable; the title defaults to the folder's name.
	r = runCLI("", []string{"CLAUDE_CODE_MESSAGING_SOCKET=/tmp/other.sock"}, "register", "--harness", "claude",
		"--claude-socket", "/s", "--claude-token", "t", "--pid", "7", "--json")
	wd, _ := os.Getwd()
	got := d.regs[1]
	if r.code != 0 || got.ID != "/tmp/other.sock" || got.Handle.ClaudeSocket != "/s" || got.Handle.ClaudeToken != "t" ||
		got.Handle.PID != 7 || got.Title != filepath.Base(wd) {
		t.Fatalf("register = %d %q; daemon got %+v", r.code, r.stderr, got)
	}
	var s wire.Session
	if json.Unmarshal([]byte(r.stdout), &s) != nil || s.ID != "/tmp/other.sock" {
		t.Fatalf("register --json = %q", r.stdout)
	}

	// Other harnesses take no Claude defaults.
	r = runCLI("", env, "register", "--harness", "codex", "--codex-thread", "th", "--pane", "%1", "--opencode-session", "ses")
	got = d.regs[2]
	if r.code != 0 || got.Handle != (wire.Handle{CodexThread: "th", Pane: "%1", OpenCodeSession: "ses"}) {
		t.Fatalf("register codex = %d %q; daemon got %+v", r.code, r.stderr, got)
	}

	// AGENTBUS_TITLE is the default title; --title still wins over it, and an empty one is unset.
	r = runCLI("", append([]string{"AGENTBUS_TITLE=named"}, env...), "register", "--harness", "claude")
	if r.code != 0 || d.regs[3].Title != "named" {
		t.Fatalf("register with AGENTBUS_TITLE = %d %q; daemon got %+v", r.code, r.stderr, d.regs[3])
	}
	r = runCLI("", append([]string{"AGENTBUS_TITLE=named"}, env...), "register", "--harness", "claude", "--title", "given")
	if r.code != 0 || d.regs[4].Title != "given" {
		t.Fatalf("register --title beside AGENTBUS_TITLE = %d %q; daemon got %+v", r.code, r.stderr, d.regs[4])
	}
	r = runCLI("", append([]string{"AGENTBUS_TITLE="}, env...), "register", "--harness", "claude")
	if r.code != 0 || d.regs[5].Title != filepath.Base(wd) {
		t.Fatalf("register with an empty AGENTBUS_TITLE = %d %q; daemon got %+v", r.code, r.stderr, d.regs[5])
	}

	// Nothing reads --pane, so help doesn't offer it.
	r = runCLI("", env, "register", "-h")
	if r.code != 0 || !strings.Contains(r.stderr, "-codex-thread") || strings.Contains(r.stderr, "-pane") || !strings.Contains(r.stderr, "-opencode-session") {
		t.Fatalf("register -h = %d %q", r.code, r.stderr)
	}

	r = runCLI("", nil, "register", "--harness", "codex")
	if r.code != 1 || !strings.Contains(r.stderr, "SPAMMY_SESSION_ID, CLAUDE_CODE_MESSAGING_SOCKET") {
		t.Fatalf("register without identity = %d %q", r.code, r.stderr)
	}
}

func TestUsage(t *testing.T) {
	start(t)
	for _, c := range []struct {
		args []string
		code int
	}{
		{nil, 2},
		{[]string{"frob"}, 2},
		{[]string{"help"}, 0},
		{[]string{"-h"}, 0},
		{[]string{"send", "-h"}, 0},
		{[]string{"send", "bob"}, 2},
		{[]string{"send", "bob", "a", "b"}, 2},
		{[]string{"send", "bob", "  "}, 2},
		{[]string{"list", "extra"}, 2},
		{[]string{"list", "--bogus"}, 2},
		{[]string{"inbox", "--limit", "-1"}, 2},
		{[]string{"inbox", "--limit", "x"}, 2},
		{[]string{"register"}, 2},
		{[]string{"register", "--harness", "vim"}, 2},
	} {
		if r := runCLI("", env, c.args...); r.code != c.code {
			t.Errorf("%q: exit %d, want %d (stderr %q)", c.args, r.code, c.code, r.stderr)
		}
	}
	if r := runCLI("", env, "help"); !strings.Contains(r.stdout, "usage: agentbus") {
		t.Errorf("help printed %q", r.stdout)
	}
}

func TestDaemonNotRunning(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + ln.Addr().String()
	ln.Close()
	setConnect(t, func() (*http.Client, string, error) { return &http.Client{}, url, nil })
	want := "agentbus daemon isn't running on this host\n"
	for _, args := range [][]string{{"list"}, {"send", "bob", "hi"}, {"inbox", "--json"}} {
		if r := runCLI("", env, args...); r.code != 3 || r.stderr != want {
			t.Errorf("%q: exit %d %q, want 3 %q", args, r.code, r.stderr, want)
		}
	}

	// The transport reporting a missing endpoint maps the same way.
	setConnect(t, func() (*http.Client, string, error) { return nil, "", os.ErrNotExist })
	if r := runCLI("", env, "list"); r.code != 3 || r.stderr != want {
		t.Errorf("missing endpoint: exit %d %q", r.code, r.stderr)
	}

	setConnect(t, func() (*http.Client, string, error) { return nil, "", fmt.Errorf("%w: no socket", local.ErrNotRunning) })
	if r := runCLI("", env, "list"); r.code != 3 || r.stderr != want {
		t.Errorf("local.ErrNotRunning: exit %d %q", r.code, r.stderr)
	}

	// Any other transport failure is a plain failure, not "not running".
	setConnect(t, func() (*http.Client, string, error) { return nil, "", errors.New("boom") })
	if r := runCLI("", env, "list"); r.code != 1 {
		t.Errorf("other failure: exit %d", r.code)
	}
}

// Stdin is bounded: a long text reaches the daemon cut just past wire.MaxText, which it refuses.
func TestStdinBounded(t *testing.T) {
	d := start(t)
	runCLI(strings.Repeat("x", wire.MaxText*2), env, "send", "host2/bob", "-")
	if n := len(d.sends[0].Text); n != wire.MaxText+1 {
		t.Fatalf("sent %d bytes, want %d", n, wire.MaxText+1)
	}
}

func TestVersion(t *testing.T) {
	if r := runCLI("", env, "version", "extra"); r.code != 2 {
		t.Fatalf("version extra: exit %d", r.code)
	}
}

func TestOpenCodeInstall(t *testing.T) {
	cfg := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", cfg)
	t.Setenv("PATH", "")
	want := filepath.Join(cfg, "opencode", "plugins", "agentbus.js")
	r := runCLI("", nil, "opencode", "install")
	if r.code != 0 || r.stdout != want+"\n" {
		t.Fatalf("opencode install = %d %q %q", r.code, r.stdout, r.stderr)
	}
	got, err := os.ReadFile(want)
	if err != nil || !bytes.Equal(got, opencode.Plugin) {
		t.Fatalf("installed plugin: %v", err)
	}
	r = runCLI("", nil, "opencode", "install", "--json")
	var out struct{ Path string }
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &out) != nil || out.Path != want {
		t.Fatalf("opencode install --json = %d %q %q", r.code, r.stdout, r.stderr)
	}
	for _, args := range [][]string{{"opencode"}, {"opencode", "remove"}, {"opencode", "install", "extra"}} {
		if r := runCLI("", nil, args...); r.code != 2 {
			t.Errorf("%v: exit %d", args, r.code)
		}
	}
}

// fakeOpenCode puts on PATH, alone, an opencode that prints out for its version.
func fakeOpenCode(t *testing.T, out string) {
	t.Helper()
	dir := t.TempDir()
	name, body := "opencode", "#!/bin/sh\necho '"+out+"'\n"
	if runtime.GOOS == "windows" {
		name, body = "opencode.cmd", "@echo "+out+"\r\n"
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
}

// The plugin is installed whatever OpenCode's version, and standard output stays its path; only a
// version known not to work with it is warned about.
func TestOpenCodeInstallWarnsOfAnOldVersion2(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	for _, tc := range []struct {
		out   string
		warns bool
	}{{"1.19.6", false}, {"opencode v2.2.7", true}, {"opencode v2.6.7", false}, {"who knows", false}} {
		t.Run(tc.out, func(t *testing.T) {
			fakeOpenCode(t, tc.out)
			r := runCLI("", nil, "opencode", "install")
			if r.code != exitOK || !strings.HasSuffix(r.stdout, "agentbus.js\n") || strings.Count(r.stdout, "\n") != 1 {
				t.Errorf("opencode install = %d %q", r.code, r.stdout)
			}
			if warned := strings.Contains(r.stderr, "2.2.7") && strings.Contains(r.stderr, "2.3.0 or later"); warned != tc.warns || !tc.warns && r.stderr != "" {
				t.Errorf("stderr = %q; want a warning: %v", r.stderr, tc.warns)
			}
			r = runCLI("", nil, "opencode", "install", "--json")
			var out struct{ Path, Warning string }
			if err := json.Unmarshal([]byte(r.stdout), &out); err != nil || r.code != exitOK || out.Path == "" || (out.Warning != "") != tc.warns {
				t.Errorf("opencode install --json = %d %q: %v", r.code, r.stdout, err)
			}
		})
	}
}

// dev01 is titles from a workstation's live sessions, which a seat launcher names <repo>-<seat> but
// agentbus registered by working folder.
var dev01 = []string{
	"agentbus-85-a-session-gets-its-own-title-back-once-n", "agentbus-90-prove-the-relay-s-v0-15-database-upgrade",
	"agentbus-91-suggest-the-closest-live-sessions-when-a", "agentbus-seat-ci-engineer-2", "aidan_local", "aidan_local-4",
	"cultureshock-pr-472-fix-2", "cultureshock-seat-ci-engineer", "cultureshock-seat-ci-engineer-health-2",
	"cultureshock-seat-engineer-light-light-mode-2", "cultureshock-seat-skill-engineer-broken-skill-2",
	"cultureshock-seat-technical-writer", "cultureshock-seat-technical-writer-2-2", "cultureshock-seat-ux-designer-admin-ui-2",
	"cultureshock-work-high-page-views", "evals-lab-seat-ci-engineer-ask-the-owner-any-assumption-or-decision-2",
	"grainboxdotcom-seat-ci-engineer-2", "homelab-seat-engineer-2", "homelab-seat-infra-engineer-dev01-disk", "memory",
	"mobile-dev-browser-seat-ci-engineer", "plansies-seat-ci-engineer", "spammy-agent-820-bump-agentbus-to-v2-and-give-sessions-th",
	"spammy-agent-seat-ux-designer", "spammy-agent-ux-designer-favs", "tagsies", "tagsies-seat-ci-engineer",
	"turnsies-seat-ci-engineer", "turnsies-seat-ci-engineer-prod-updated-2", "tmp",
}

func TestClosest(t *testing.T) {
	var sessions []wire.Session
	for i, title := range dev01 {
		sessions = append(sessions, wire.Session{ID: fmt.Sprint("s", i), Host: "dev01", Title: title, Status: wire.StatusIdle})
	}
	sessions = append(sessions,
		wire.Session{ID: "me", Host: "dev01", Title: "cultureshock-seat-ci-engineer-me", Status: wire.StatusIdle},
		wire.Session{ID: "old", Host: "dev01", Title: "cultureshock-seat-ci-engineers", Status: wire.StatusGone},
		wire.Session{ID: "s9", Host: "dev04", Title: "spammy-agent-seat-ci-engineer-npm", Status: wire.StatusIdle},
	)
	names := func(ss []wire.Session) []string {
		var out []string
		for _, s := range ss {
			out = append(out, s.Host+"/"+s.Title)
		}
		return out
	}
	for _, tc := range []struct {
		to    string
		first string
		among string
	}{
		{to: "cultureshock-ci-engineer", first: "dev01/cultureshock-seat-ci-engineer"},
		{to: "agentbus-ci-engineer", among: "dev01/agentbus-seat-ci-engineer-2"},
		{to: "Turnsies-CI-Engineer", first: "dev01/turnsies-seat-ci-engineer"},
		// A typo.
		{to: "plansies-seat-ci-enginer", first: "dev01/plansies-seat-ci-engineer"},
		// host/title: the wrong host, and a title near one on the right host.
		{to: "dev04/plansies-seat-ci-engineer", first: "dev01/plansies-seat-ci-engineer"},
		{to: "dev04/spammy-agent-ci-engineer", first: "dev04/spammy-agent-seat-ci-engineer-npm"},
	} {
		got := names(closest(tc.to, sessions, "dev01", "me"))
		if len(got) == 0 || len(got) > 3 || (tc.first != "" && got[0] != tc.first) || (tc.among != "" && !slices.Contains(got, tc.among)) {
			t.Errorf("closest(%q) = %q", tc.to, got)
		}
		// Never the asking session, nor one that has ended.
		if slices.Contains(got, "dev01/cultureshock-seat-ci-engineer-me") || slices.Contains(got, "dev01/cultureshock-seat-ci-engineers") {
			t.Errorf("closest(%q) = %q, suggesting the caller or a gone session", tc.to, got)
		}
	}
	for _, to := range []string{"bob", "tom", "mem", "dev01/bob", "x", "zzzzzzzzzzzzzzzzzzzzzzzz", strings.Repeat("a", wire.MaxName*4)} {
		if got := closest(to, sessions, "dev01", "me"); len(got) != 0 {
			t.Errorf("closest(%q) = %q, want none", to, names(got))
		}
	}
}

func TestSendToAnUnknownTitle(t *testing.T) {
	d := start(t)
	d.sessions = []wire.Session{
		{ID: "spammy-1", Host: "host1", Title: "cultureshock-seat-ci-engineer-2", Status: wire.StatusIdle},
		{ID: "s2", Host: "host1", Title: "cultureshock-seat-ci-engineer", Status: wire.StatusIdle},
		{ID: "s3", Host: "host2", Title: "cultureshock-seat-technical-writer", Status: wire.StatusIdle},
		{ID: "s4", Host: "host2", Title: "bobby-tables", Status: wire.StatusIdle},
	}
	r := runCLI("", env, "send", "cultureshock-ci-engineer", "hi")
	want := "the closest live sessions:\n  host1/cultureshock-seat-ci-engineer\nnot sent: no session is \"cultureshock-ci-engineer\"\n"
	if r.code != 1 || r.stderr != want || r.stdout != "" {
		t.Fatalf("unknown title = %d %q, want %q", r.code, r.stderr, want)
	}
	r = runCLI("", env, "send", "cultureshock-ci-engineer", "hi", "--json")
	var we wire.Error
	if r.code != 1 || json.Unmarshal([]byte(r.stderr), &we) != nil || we.Code != wire.ErrUnknownTo ||
		len(we.Candidates) != 1 || we.Candidates[0].ID != "s2" {
		t.Fatalf("unknown title --json = %d %q", r.code, r.stderr)
	}
	// A miss by host/title.
	r = runCLI("", env, "send", "host2/cultureshock-technical-writer", "hi")
	if r.code != 1 || !strings.HasSuffix(r.stderr, "\n  host2/cultureshock-seat-technical-writer\nnot sent: no session is \"host2/cultureshock-technical-writer\"\n") {
		t.Fatalf("unknown host/title = %d %q", r.code, r.stderr)
	}
	// Nothing close.
	r = runCLI("", env, "send", "bobb", "hi")
	if r.code != 1 || r.stderr != "not sent: no session is \"bobb\"\n" {
		t.Fatalf("nothing close = %d %q", r.code, r.stderr)
	}
	if r = runCLI("", env, "send", "bobb", "hi", "--json"); r.code != 1 || strings.Contains(r.stderr, "candidates") {
		t.Fatalf("nothing close --json = %d %q", r.code, r.stderr)
	}
}
