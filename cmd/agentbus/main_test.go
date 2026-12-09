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
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/local"
	"github.com/awojtas/agentbus/wire"
)

// fakeDaemon answers the Local API with canned data and records what it was sent.
type fakeDaemon struct {
	mu      sync.Mutex
	headers []string
	sends   []wire.SendRequest
	// waits says, for each send, whether it asked to wait for the delivery result.
	waits   []bool
	regs    []wire.Registration
	inboxes []wire.InboxRequest
}

var sent = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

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
		reply(200, []wire.Session{
			{ID: "s1", Host: "host1", Title: "alice", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
			{ID: "s2", Host: "host2", Title: "bob", Harness: wire.HarnessCodex, Status: wire.StatusBusy},
		})
	case "/v1/send":
		var req wire.SendRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.sends = append(d.sends, req)
		d.waits = append(d.waits, r.URL.Query().Get("wait") != "0")
		switch {
		case req.From["SPAMMY_SESSION_ID"] == "":
			reply(403, wire.Error{Code: wire.ErrUnknownSender, Message: "this session isn't registered"})
		case req.To == "bob":
			reply(409, wire.Error{Code: wire.ErrAmbiguous, Message: `more than one session is titled "bob"`,
				Candidates: []wire.Session{{Host: "host1", Title: "bob"}, {Host: "host2", Title: "bob"}}})
		case req.Thread == "nope":
			reply(404, wire.Error{Code: wire.ErrUnknownThread, Message: "no thread nope"})
		default:
			th := req.Thread
			if th == "" {
				th = "t1"
			}
			reply(200, wire.Message{ID: req.ID, Thread: th, To: req.To, ToHost: "host1", ToTitle: "boss", Kind: req.Kind, Text: req.Text, State: wire.StateDelivered})
		}
	case "/v1/inbox":
		var req wire.InboxRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.inboxes = append(d.inboxes, req)
		reply(200, []wire.Message{{ID: "m1", Thread: "t1", FromHost: "host1", FromTitle: "alice", ToHost: "host2",
			ToTitle: "bob", Kind: wire.KindMessage, Text: "hello\nsecond line", State: wire.StateQueued, Sent: sent}})
	case "/v1/register":
		var req wire.Registration
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.regs = append(d.regs, req)
		reply(200, wire.Session{ID: req.ID, Host: "host1", Title: req.Title, Harness: req.Harness, Status: wire.StatusIdle})
	case "/v1/children":
		reply(200, []wire.Child{{
			Session:        wire.Session{Host: "host1", Title: "kid", Harness: wire.HarnessClaude, Status: wire.StatusBusy},
			LastCompletion: &wire.Message{Text: "done: shipped", Sent: sent},
		}})
	default:
		reply(404, wire.Error{Code: wire.ErrBadRequest, Message: "no route"})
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

func TestList(t *testing.T) {
	d := start(t)
	r := runCLI("", env, "list")
	want := "host1/alice  claude  idle\nhost2/bob    codex   busy\n"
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
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &ss) != nil || len(ss) != 2 {
		t.Fatalf("list --json = %d %q", r.code, r.stdout)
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
}

func TestRefusals(t *testing.T) {
	start(t)
	r := runCLI("", env, "send", "bob", "hi")
	want := "more than one session is titled \"bob\"\n  host1/bob\n  host2/bob\n"
	if r.code != 1 || r.stderr != want || r.stdout != "" {
		t.Fatalf("ambiguous = %d %q, want %q", r.code, r.stderr, want)
	}

	r = runCLI("", env, "send", "bob", "hi", "--json")
	var we wire.Error
	if r.code != 1 || json.Unmarshal([]byte(r.stderr), &we) != nil || we.Code != wire.ErrAmbiguous || len(we.Candidates) != 2 {
		t.Fatalf("ambiguous --json = %d %q", r.code, r.stderr)
	}

	r = runCLI("", nil, "send", "alice", "hi")
	if r.code != 1 || r.stderr != "this session isn't registered\n" {
		t.Fatalf("unknown sender = %d %q", r.code, r.stderr)
	}
}

func TestInbox(t *testing.T) {
	d := start(t)
	r := runCLI("", env, "inbox", "--limit", "5")
	want := "t1  " + sent.Local().Format("2006-01-02 15:04") + "  host1/alice → host2/bob  queued  hello…\n"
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

	r := runCLI("", env, "register", "--harness", "claude", "--title", "alice", "--group", "g", "--parent", "spammy-0")
	if r.code != 0 || r.stdout != "registered host1/alice\n" {
		t.Fatalf("register = %d %q %q", r.code, r.stdout, r.stderr)
	}
	want := wire.Registration{ID: "spammy-1", Title: "alice", Group: "g", Harness: wire.HarnessClaude, ParentID: "spammy-0",
		Handle: wire.Handle{ClaudeSocket: "/tmp/cc.sock", ClaudeToken: "tok", PID: 4242}}
	if d.regs[0] != want {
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

	r = runCLI("", nil, "register", "--harness", "codex")
	if r.code != 1 || !strings.Contains(r.stderr, "SPAMMY_SESSION_ID, CLAUDE_CODE_MESSAGING_SOCKET") {
		t.Fatalf("register without identity = %d %q", r.code, r.stderr)
	}
}

func TestChildren(t *testing.T) {
	start(t)
	r := runCLI("", env, "children")
	want := "host1/kid  claude  busy\n  done " + sent.Local().Format("2006-01-02 15:04") + ": done: shipped\n"
	if r.code != 0 || r.stdout != want {
		t.Fatalf("children = %d %q, want %q", r.code, r.stdout, want)
	}
	r = runCLI("", env, "children", "--json")
	var kids []wire.Child
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &kids) != nil || kids[0].LastCompletion == nil {
		t.Fatalf("children --json = %d %q", r.code, r.stdout)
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

func TestReport(t *testing.T) {
	d := start(t)
	r := runCLI("Merged.\n===AGENTDECK_DONE=== status=ok summary=PR merged\n", env, "report", "-")
	if r.code != 0 || !strings.HasPrefix(r.stdout, "reported completion to host1/boss · thread t1") {
		t.Fatalf("report = %d %q %q", r.code, r.stdout, r.stderr)
	}
	got := d.sends[0]
	if got.To != "" || got.Thread != "" || got.Kind != wire.KindCompletion || !got.Urgent || got.Text != "Done (ok): PR merged" {
		t.Fatalf("daemon got %+v", got)
	}
	if d.waits[0] {
		t.Error("a report waited for its delivery")
	}
	if r := runCLI("", env, "report", "Still going."); r.code != 0 || d.sends[1].Kind != wire.KindProgress || d.sends[1].Urgent {
		t.Fatalf("progress = %d %q, sent %+v", r.code, r.stderr, d.sends[1])
	}
	if r := runCLI(" ", env, "report", "-"); r.code != 2 {
		t.Fatalf("an empty report exited %d", r.code)
	}
}
