package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v2/wire"
)

// threadsDaemon answers a person's routes with canned data and records what it was sent.
type threadsDaemon struct {
	mu      sync.Mutex
	queries []string
	posts   []wire.PersonPostRequest
	mutes   []wire.MuteRequest
}

var (
	alice = wire.Party{ID: "a", Host: "host1", Title: "alice"}
	bob   = wire.Party{ID: "b", Host: "host2", Title: "bob"}
)

func (d *threadsDaemon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	reply := func(code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	d.queries = append(d.queries, r.Method+" "+r.URL.RequestURI())
	switch {
	case r.URL.Path == "/v1/config":
		reply(200, wire.Config{Protocol: wire.ProtocolVersion, Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID"}})
	case r.URL.Path == "/v1/threads":
		reply(200, wire.ThreadPage{Threads: []wire.Thread{
			{ID: "t1", A: alice, B: bob, Messages: 3, Muted: true,
				Last: wire.Message{FromTitle: wire.Person, Person: true, Text: "stop\nnow", Sent: sent}},
			{ID: "t2", A: bob, B: alice, Messages: 1,
				Last: wire.Message{FromHost: "host2", FromTitle: "bob", Text: "hi", Sent: sent}},
		}, Next: "42"})
	case r.URL.Path == "/v1/threads/t1":
		reply(200, wire.ThreadView{Thread: wire.Thread{ID: "t1", A: alice, B: bob, Messages: 2}, Messages: []wire.Message{
			{ID: "m1", FromHost: "host1", FromTitle: "alice", ToHost: "host2", ToTitle: "bob", Text: "one\ntwo", State: wire.StateDelivered, Sent: sent},
			{ID: "p1", FromTitle: wire.Person, Person: true, ToHost: "host1", ToTitle: "alice", Text: "stop", State: wire.StateFailed,
				Reason: "the session has ended", Sent: sent.Add(time.Minute)},
		}})
	case r.URL.Path == "/v1/threads/t1/post":
		var req wire.PersonPostRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.posts = append(d.posts, req)
		if req.From["SPAMMY_SESSION_ID"] != "" {
			reply(403, wire.Error{Code: wire.ErrNotPerson, Message: "only a person posts"})
			return
		}
		reply(200, []wire.Message{{ID: req.ID + "-1", ToHost: "host1", ToTitle: "alice", State: wire.StateQueued},
			{ID: req.ID + "-2", ToHost: "host2", ToTitle: "bob", State: wire.StateQueued}})
	case r.URL.Path == "/v1/mute":
		var req wire.MuteRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.mutes = append(d.mutes, req)
		w.WriteHeader(http.StatusNoContent)
	default:
		reply(404, wire.Error{Code: wire.ErrUnknownThread, Message: "no thread " + r.URL.Path})
	}
}

func startThreads(t *testing.T) *threadsDaemon {
	t.Helper()
	d := &threadsDaemon{}
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	return d
}

// A person's terminal: no session's identity.
var personEnv = []string{"HOME=/home/me"}

func TestThreads(t *testing.T) {
	d := startThreads(t)
	r := runCLI("", personEnv, "threads", "--session", "bob", "--limit", "2")
	when := sent.Local().Format("2006-01-02 15:04")
	want := "t1  " + when + "  host1/alice ↔ host2/bob  3  muted  person: stop…\n" +
		"t2  " + when + "  host2/bob ↔ host1/alice  1         bob: hi\n" +
		"more: agentbus threads --session bob --limit 2 --before 42\n"
	if r.code != 0 || r.stdout != want {
		t.Fatalf("threads = %d %q %q, want %q", r.code, r.stdout, r.stderr, want)
	}
	if q := d.queries[len(d.queries)-1]; q != "GET /v1/threads?limit=2&session=bob" {
		t.Errorf("query = %q", q)
	}
	if r := runCLI("", personEnv, "threads", "--limit", "-1"); r.code != exitUsage {
		t.Errorf("a negative limit: %d", r.code)
	}
	r = runCLI("", personEnv, "threads", "--json")
	var page wire.ThreadPage
	if err := json.Unmarshal([]byte(r.stdout), &page); err != nil || len(page.Threads) != 2 {
		t.Errorf("threads --json = %q, %v", r.stdout, err)
	}
}

func TestThread(t *testing.T) {
	startThreads(t)
	r := runCLI("", personEnv, "thread", "t1")
	when := sent.Local().Format("2006-01-02 15:04")
	later := sent.Add(time.Minute).Local().Format("2006-01-02 15:04")
	want := "thread t1 · host1/alice ↔ host2/bob · 2 messages\n\n" +
		when + "  host1/alice → host2/bob  delivered\n  one\n  two\n\n" +
		later + "  person → host1/alice  failed: the session has ended\n  stop\n"
	if r.code != 0 || r.stdout != want {
		t.Fatalf("thread = %d %q %q, want %q", r.code, r.stdout, r.stderr, want)
	}
	if r := runCLI("", personEnv, "thread", "nope"); r.code != exitRefused || !strings.Contains(r.stderr, "no thread") {
		t.Errorf("an unknown thread = %+v", r)
	}
	if r := runCLI("", personEnv, "thread"); r.code != exitUsage {
		t.Errorf("no thread = %+v", r)
	}
}

func TestPost(t *testing.T) {
	d := startThreads(t)
	r := runCLI("both of you\n", personEnv, "post", "t1", "-")
	want := "posted p-1 to host1/alice · queued\nposted p-2 to host2/bob · queued\n"
	if r.code != 0 || strings.ReplaceAll(r.stdout, d.posts[0].ID, "p") != want {
		t.Fatalf("post = %d %q %q, want %q", r.code, r.stdout, r.stderr, want)
	}
	if p := d.posts[0]; p.Text != "both of you" || p.To != "" || len(p.From) != 0 {
		t.Errorf("post sent %+v", p)
	}
	runCLI("", personEnv, "post", "--to", "host2/bob", "t1", "just you")
	if p := d.posts[1]; p.To != "host2/bob" || p.Text != "just you" {
		t.Errorf("post --to sent %+v", p)
	}
	// From inside an agent session the daemon refuses it.
	if r := runCLI("", env, "post", "t1", "hi"); r.code != exitRefused || !strings.Contains(r.stderr, "only a person") {
		t.Errorf("a post from a session = %+v", r)
	}
	if r := runCLI("", personEnv, "post", "t1", "  "); r.code != exitUsage {
		t.Errorf("an empty post = %+v", r)
	}
}

func TestMute(t *testing.T) {
	d := startThreads(t)
	for _, tc := range []struct {
		args []string
		out  string
		want wire.MuteRequest
	}{
		{[]string{"mute", "t1"}, "muted thread t1\n", wire.MuteRequest{Thread: "t1", Muted: true}},
		{[]string{"unmute", "t1"}, "unmuted thread t1\n", wire.MuteRequest{Thread: "t1"}},
		{[]string{"mute", "--session", "host2/bob"}, "muted session host2/bob\n", wire.MuteRequest{Session: "host2/bob", Muted: true}},
		{[]string{"unmute", "--session", "bob"}, "unmuted session bob\n", wire.MuteRequest{Session: "bob"}},
	} {
		r := runCLI("", personEnv, tc.args...)
		got := d.mutes[len(d.mutes)-1]
		if r.code != 0 || r.stdout != tc.out || got.Thread != tc.want.Thread || got.Session != tc.want.Session || got.Muted != tc.want.Muted {
			t.Errorf("%v = %d %q %q, sent %+v", tc.args, r.code, r.stdout, r.stderr, got)
		}
	}
	for _, args := range [][]string{{"mute"}, {"mute", "t1", "--session", "bob"}, {"unmute", "a", "b"}} {
		if r := runCLI("", personEnv, args...); r.code != exitUsage {
			t.Errorf("%v = %+v, want usage", args, r)
		}
	}
}
