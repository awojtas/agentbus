package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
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

// longText is a message that previews cut.
var longText = strings.Repeat("agreed ", 30) + "to the end"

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
		}, Next: "42", History: &wire.History{Since: brokerStart}})
	case r.URL.Path == "/v1/threads/t1":
		reply(200, wire.ThreadView{Thread: wire.Thread{ID: "t1", A: alice, B: bob, Messages: 2}, Messages: []wire.Message{
			{ID: "m1", FromHost: "host1", FromTitle: "alice", ToHost: "host2", ToTitle: "bob", Text: "one\ntwo", State: wire.StateDelivered, Sent: sent},
			{ID: "p1", FromTitle: wire.Person, Person: true, ToHost: "host1", ToTitle: "alice", Text: "stop", State: wire.StateFailed,
				Reason: "the session has ended", Sent: sent.Add(time.Minute)},
		}})
	case r.URL.Path == "/v1/threads/long":
		reply(200, wire.ThreadView{Thread: wire.Thread{ID: "long", A: alice, B: bob, Messages: 1}, Messages: []wire.Message{
			{ID: "m1", FromHost: "host1", FromTitle: "alice", ToHost: "host2", ToTitle: "bob", Text: longText, State: wire.StateDelivered, Sent: sent}}})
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
		"more: agentbus threads --session bob --limit 2 --before 42\n" +
		"history: since " + brokerStart.Local().Format("2006-01-02 15:04") + "\n"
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

// A muted session is marked on the session, and a muted thread on the thread, so that a person sees
// which unmute to run.
func TestThreadsMarkWhatIsMuted(t *testing.T) {
	mutedBob := bob
	mutedBob.Muted = true
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	for _, th := range []wire.Thread{
		{ID: "t1", A: alice, B: mutedBob},
		{ID: "t2", A: alice, B: bob, Muted: true},
		{ID: "t3", A: mutedBob, B: alice, Muted: true},
		{ID: "t4", A: alice, B: bob},
	} {
		d.views[th.ID] = &wire.ThreadView{Thread: th}
	}
	f := startFollow(t, d, "threads", "--follow")
	f.settle()
	for i, id := range []string{"t4", "t3", "t2", "t1"} {
		d.add(msg(id, "m"+id, alice, bob, "hi "+id, time.Duration(i)*time.Minute))
		f.wait(f.stdout, "alice: hi "+id+"\n", 1)
	}
	f.interrupt()

	at := func(minutes int) string {
		return sent.Add(time.Duration(minutes) * time.Minute).Local().Format("2006-01-02 15:04")
	}
	want := "t1  " + at(3) + "  host1/alice ↔ host2/bob (muted)  1         alice: hi t1\n" +
		"t2  " + at(2) + "  host1/alice ↔ host2/bob          1  muted  alice: hi t2\n" +
		"t3  " + at(1) + "  host2/bob (muted) ↔ host1/alice  1  muted  alice: hi t3\n" +
		"t4  " + at(0) + "  host1/alice ↔ host2/bob          1         alice: hi t4\n"
	if r := runCLI("", personEnv, "threads"); r.code != 0 || r.stdout != want {
		t.Errorf("threads = %d %q %q, want %q", r.code, r.stdout, r.stderr, want)
	}
	for _, tc := range []struct{ id, head, follow string }{
		{"t1", "host1/alice ↔ host2/bob (muted) · 1 messages\n", "host1/alice ↔ host2/bob (muted)  1    queued"},
		{"t2", "host1/alice ↔ host2/bob · 1 messages · muted\n", "host1/alice ↔ host2/bob  1  muted  queued"},
		{"t3", "host2/bob (muted) ↔ host1/alice · 1 messages · muted\n", "host2/bob (muted) ↔ host1/alice  1  muted  queued"},
		{"t4", "host1/alice ↔ host2/bob · 1 messages\n", "host1/alice ↔ host2/bob  1    queued"},
	} {
		if r := runCLI("", personEnv, "thread", tc.id); r.code != 0 || !strings.HasPrefix(r.stdout, "thread "+tc.id+" · "+tc.head) {
			t.Errorf("thread %s = %d %q %q, want %q", tc.id, r.code, r.stdout, r.stderr, tc.head)
		}
		if !strings.Contains(f.stdout.String(), tc.follow+"  alice: hi "+tc.id+"\n") {
			t.Errorf("threads --follow = %q, want %q", f.stdout.String(), tc.follow)
		}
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

// liveDaemon is a daemon whose threads change while a follow runs.
type liveDaemon struct {
	mu      sync.Mutex
	views   map[string]*wire.ThreadView
	order   []string // thread IDs, newest activity first
	down    bool
	queries []string
	// broken is a thread whose reads fail as when the broker can't be reached.
	broken string
}

func (d *liveDaemon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queries = append(d.queries, r.URL.RequestURI())
	reply := func(code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	if r.URL.Path == "/v1/threads" {
		var page wire.ThreadPage
		for _, id := range d.order {
			if s := r.URL.Query().Get("session"); s != "" && d.views[id].Thread.A.Title != s && d.views[id].Thread.B.Title != s {
				continue
			}
			page.Threads = append(page.Threads, d.views[id].Thread)
		}
		reply(200, page)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/threads/")
	if id == d.broken {
		reply(502, wire.Error{Code: wire.ErrInternal, Message: "the broker didn't answer"})
		return
	}
	v, ok := d.views[id]
	if !ok {
		reply(404, wire.Error{Code: wire.ErrUnknownThread, Message: "no thread " + r.URL.Path})
		return
	}
	out := *v
	if n, _ := strconv.Atoi(r.URL.Query().Get("limit")); n > 0 && n < len(out.Messages) {
		out.Messages = out.Messages[len(out.Messages)-n:]
	}
	w.Header().Set(wire.VersionHeader, "7")
	reply(200, out)
}

// add puts m on its thread, starting the thread when it is new, and makes the thread the newest.
func (d *liveDaemon) add(m wire.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	v, ok := d.views[m.Thread]
	if !ok {
		a := wire.Party{Host: m.FromHost, Title: m.FromTitle}
		b := wire.Party{Host: m.ToHost, Title: m.ToTitle}
		v = &wire.ThreadView{Thread: wire.Thread{ID: m.Thread, A: a, B: b, Created: m.Sent}}
		d.views[m.Thread] = v
	}
	v.Messages = append(v.Messages, m)
	v.Thread.Messages, v.Thread.Last = len(v.Messages), m
	d.order = append([]string{m.Thread}, slices.DeleteFunc(d.order, func(id string) bool { return id == m.Thread })...)
}

// set changes message id's state on its thread.
func (d *liveDaemon) set(thread, id string, state wire.State, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	v := d.views[thread]
	for i := range v.Messages {
		if v.Messages[i].ID == id {
			v.Messages[i].State, v.Messages[i].Reason, v.Messages[i].Updated = state, reason, v.Messages[i].Sent.Add(time.Minute)
			if v.Thread.Last.ID == id {
				v.Thread.Last = v.Messages[i]
			}
		}
	}
}

// queried is the query of request i, from the end when i is negative.
func (d *liveDaemon) queried(i int) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i < 0 {
		i += len(d.queries)
	}
	return d.queries[i]
}

func (d *liveDaemon) setBroken(thread string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.broken = thread
}

func (d *liveDaemon) setDown(down bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.down = down
}

func msg(thread, id string, from, to wire.Party, text string, at time.Duration) wire.Message {
	return wire.Message{ID: id, Thread: thread, FromHost: from.Host, FromTitle: from.Title, ToHost: to.Host, ToTitle: to.Title,
		Text: text, State: wire.StateQueued, Sent: sent.Add(at), Updated: sent.Add(at)}
}

// syncBuffer is written by a running follow while the test reads it.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// following is a follow running in the background against a liveDaemon.
type following struct {
	t              *testing.T
	d              *liveDaemon
	stdout, stderr *syncBuffer
	stop           context.CancelFunc
	code           chan int
}

func startFollow(t *testing.T, d *liveDaemon, args ...string) *following {
	t.Helper()
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.down {
			return nil, "", fmt.Errorf("%w: dial: connection refused", client.ErrNotRunning)
		}
		return srv.Client(), srv.URL, nil
	})
	oldEvery, oldInt := followEvery, interrupted
	t.Cleanup(func() { followEvery, interrupted = oldEvery, oldInt })
	followEvery = 5 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	interrupted = func() (context.Context, context.CancelFunc) { return ctx, cancel }
	f := &following{t: t, d: d, stdout: &syncBuffer{}, stderr: &syncBuffer{}, stop: cancel, code: make(chan int, 1)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.code <- run(args, personEnv, strings.NewReader(""), f.stdout, f.stderr)
	}()
	// Before the globals go back, even when the test failed before its Ctrl-C.
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return f
}

// wait waits for want to appear count times on out, then for a few more polls, so that a line
// printed twice would show.
func (f *following) wait(out *syncBuffer, want string, count int) {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for strings.Count(out.String(), want) < count {
		if time.Now().After(deadline) {
			f.t.Fatalf("waited for %d of %q; got stdout %q stderr %q", count, want, f.stdout.String(), f.stderr.String())
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * followEvery)
	if n := strings.Count(out.String(), want); n != count {
		f.t.Fatalf("%q printed %d times, want %d; stdout %q", want, n, count, out.String())
	}
}

// settle waits for the follow's first few polls, so that what changes next is new to it.
func (f *following) settle() {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.d.mu.Lock()
		n := len(f.d.queries)
		f.d.mu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			f.t.Fatal("the follow never polled")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * followEvery)
}

// interrupt is Ctrl-C: the follow exits 0.
func (f *following) interrupt() {
	f.t.Helper()
	f.stop()
	select {
	case code := <-f.code:
		if code != exitOK {
			f.t.Fatalf("follow exited %d after Ctrl-C; stderr %q", code, f.stderr.String())
		}
	case <-time.After(5 * time.Second):
		f.t.Fatal("follow didn't stop on Ctrl-C")
	}
}

var carol = wire.Party{Host: "host1", Title: "carol"}

func TestThreadsFollow(t *testing.T) {
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	d.add(msg("t0", "old", alice, carol, "before the follow", 0))
	f := startFollow(t, d, "threads", "--follow")
	f.settle()
	d.add(msg("t1", "m1", alice, bob, "can you look?\nsecond line", time.Minute))
	when := sent.Add(time.Minute).Local().Format("2006-01-02 15:04")
	f.wait(f.stdout, "t1  "+when+"  host1/alice ↔ host2/bob  1    queued  alice: can you look?…\n", 1)
	d.add(msg("t1", "m2", bob, alice, "yes", 2*time.Minute))
	d.add(msg("t1", "m3", bob, alice, "done", 2*time.Minute+time.Second))
	f.wait(f.stdout, "bob: yes\n", 1)
	f.wait(f.stdout, "bob: done\n", 1)
	// A message already printed changes state, on a thread whose newest message is another.
	d.set("t1", "m1", wire.StateFailed, "the session has ended")
	f.wait(f.stdout, "failed: the session has ended  alice: can you look?…\n", 1)
	d.set("t1", "m3", wire.StateDelivered, "")
	f.wait(f.stdout, "delivered  bob: done\n", 1)
	if strings.Contains(f.stdout.String(), "before the follow") {
		t.Errorf("printed a message from before the follow: %q", f.stdout.String())
	}
	f.interrupt()
}

func TestThreadsFollowSession(t *testing.T) {
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	f := startFollow(t, d, "threads", "--follow", "--session", "carol", "--json")
	f.settle()
	d.add(msg("t1", "m1", alice, bob, "not carol's", time.Minute))
	d.add(msg("t2", "m2", alice, carol, "carol's", 2*time.Minute))
	f.wait(f.stdout, `"text":"carol's"`, 1)
	f.interrupt()
	if strings.Contains(f.stdout.String(), "not carol's") {
		t.Errorf("--session didn't narrow the follow: %q", f.stdout.String())
	}
	for _, line := range strings.Split(strings.TrimSpace(f.stdout.String()), "\n") {
		var m wire.Message
		if err := json.Unmarshal([]byte(line), &m); err != nil || m.Thread != "t2" {
			t.Errorf("--json line %q: %+v, %v", line, m, err)
		}
	}
	if q := d.queried(0); q != "/v1/threads?session=carol" {
		t.Errorf("query = %q", q)
	}
}

func TestThreadsFollowDaemonAway(t *testing.T) {
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	f := startFollow(t, d, "threads", "--follow")
	f.settle()
	d.setDown(true)
	f.wait(f.stderr, "daemon isn't running", 1)
	d.add(msg("t1", "m1", alice, bob, "while it was away", time.Minute))
	d.setDown(false)
	f.wait(f.stderr, "the daemon is back", 1)
	f.wait(f.stdout, "alice: while it was away\n", 1)
	f.interrupt()
}

// A poll that fails partway, after reading one thread, still prints what that thread had.
func TestThreadsFollowFailsPartway(t *testing.T) {
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	f := startFollow(t, d, "threads", "--follow")
	f.settle()
	d.setDown(true)
	d.setBroken("t2")
	d.add(msg("t2", "m2", bob, carol, "unread", time.Minute))
	d.add(msg("t1", "m1", alice, bob, "read first", 2*time.Minute))
	d.setDown(false)
	f.wait(f.stdout, "alice: read first\n", 1)
	d.setBroken("")
	f.wait(f.stdout, "bob: unread\n", 1)
	f.interrupt()
}

func TestThreadFollow(t *testing.T) {
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	d.add(msg("t1", "m1", alice, bob, "first", 0))
	d.add(msg("t1", "m2", bob, alice, "second", time.Minute))
	f := startFollow(t, d, "thread", "t1", "--follow", "--limit", "1")
	later := sent.Add(time.Minute).Local().Format("2006-01-02 15:04")
	f.wait(f.stdout, "thread t1 · host1/alice ↔ host2/bob · 2 messages\n\n"+later+"  host2/bob → host1/alice  queued, message m2\n  second\n", 1)
	d.add(msg("t1", "m3", alice, bob, "third\nline two", 2*time.Minute))
	f.wait(f.stdout, "  third\n  line two\n", 1)
	d.set("t1", "m2", wire.StateFailed, "the session has ended")
	f.wait(f.stdout, "host2/bob → host1/alice  failed: the session has ended (was queued)\n  second\n", 1)
	f.interrupt()
	if strings.Contains(f.stdout.String(), "first") {
		t.Errorf("printed a message --limit left out: %q", f.stdout.String())
	}
	if q := d.queried(-1); !strings.Contains(q, "since=7") {
		t.Errorf("follow didn't wait with since: %q", q)
	}
}

func TestThreadFollowJSONAndRefusal(t *testing.T) {
	d := &liveDaemon{views: map[string]*wire.ThreadView{}}
	d.add(msg("t1", "m1", alice, bob, "first", 0))
	f := startFollow(t, d, "thread", "t1", "--follow", "--json")
	f.wait(f.stdout, `"id":"m1"`, 1)
	d.set("t1", "m1", wire.StateDelivered, "")
	f.wait(f.stdout, `"state":"delivered"`, 1)
	f.interrupt()
	if n := strings.Count(f.stdout.String(), "\n"); n != 2 {
		t.Errorf("want two JSON lines, got %q", f.stdout.String())
	}
	// A refusal other than the daemon being away ends the follow as the command would.
	f = startFollow(t, d, "thread", "nope", "--follow")
	select {
	case code := <-f.code:
		if code != exitRefused || !strings.Contains(f.stderr.String(), "no thread") {
			t.Errorf("an unknown thread = %d %q", code, f.stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("following an unknown thread didn't stop")
	}
	if r := runCLI("", personEnv, "threads", "--follow", "--before", "4"); r.code != exitUsage {
		t.Errorf("--follow with --before = %+v", r)
	}
}

// failedDaemon answers /v1/threads with failed messages when the query asks for them, and records
// each query.
type failedDaemon struct {
	queries []string
	page    wire.ThreadPage
}

func (d *failedDaemon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.queries = append(d.queries, r.URL.RawQuery)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(d.page)
}

func TestThreadsFailed(t *testing.T) {
	d := &failedDaemon{page: wire.ThreadPage{Threads: []wire.Thread{
		{ID: "t1", A: alice, B: bob, Messages: 4, Last: wire.Message{ID: "m3", FromHost: "host1", FromTitle: "alice",
			ToHost: "host2", ToTitle: "bob", Text: "are you\nthere", State: wire.StateFailed,
			Reason: "the session isn't registered on host2", Sent: sent}},
		{ID: "t2", A: bob, B: alice, Messages: 1, Last: wire.Message{ID: "m1", FromHost: "host2", FromTitle: "bob",
			ToHost: "host1", ToTitle: "alice", Text: "hi", State: wire.StateFailed, Reason: "no\tpane\n", Sent: sent.Add(-time.Hour)}},
	}, Next: "42"}}
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })

	r := runCLI("", personEnv, "threads", "--failed", "--since", "72h", "--session", "bob", "--limit", "2")
	when := sent.Local().Format("2006-01-02 15:04")
	earlier := sent.Add(-time.Hour).Local().Format("2006-01-02 15:04")
	if r.code != exitOK {
		t.Fatalf("threads --failed = %+v", r)
	}
	for _, line := range []string{
		"t1  " + when + "  host1/alice → host2/bob  the session isn't registered on host2  are you…",
		// A reason a harness wrote over lines stays on its message's line.
		"t2  " + earlier + "  host2/bob → host1/alice  no pane                                hi",
		"more: agentbus threads --failed --since 72h --session bob --limit 2 --before 42",
	} {
		if !strings.Contains(r.stdout, line) {
			t.Errorf("threads --failed lacks %q:\n%s", line, r.stdout)
		}
	}
	if q := d.queries[len(d.queries)-1]; q != "failed=72h0m0s&limit=2&session=bob" {
		t.Errorf("query = %q", q)
	}
	// By default the period stats takes.
	if r := runCLI("", personEnv, "threads", "--failed", "--json"); r.code != exitOK || d.queries[len(d.queries)-1] != "failed=24h0m0s" {
		t.Errorf("threads --failed --json = %+v, query %q", r, d.queries[len(d.queries)-1])
	} else {
		var page wire.ThreadPage
		if err := json.Unmarshal([]byte(r.stdout), &page); err != nil || len(page.Threads) != 2 || page.Threads[0].Last.Reason == "" {
			t.Errorf("threads --failed --json = %q, %v", r.stdout, err)
		}
	}

	d.page = wire.ThreadPage{Threads: []wire.Thread{}}
	if r := runCLI("", personEnv, "threads", "--failed"); r.code != exitOK || r.stdout != "(No failed messages in the last 24h)\n" {
		t.Errorf("threads --failed with none = %+v", r)
	}
	for _, args := range [][]string{
		{"threads", "--since", "24h"},
		{"threads", "--failed", "--since", "0s"},
		{"threads", "--failed", "--follow"},
	} {
		if r := runCLI("", personEnv, args...); r.code != exitUsage {
			t.Errorf("%v = %+v, want usage", args, r)
		}
	}
}

func TestThreadsFound(t *testing.T) {
	d := startThreads(t)
	when := sent.Local().Format("2006-01-02 15:04")
	for _, c := range []struct {
		args        []string
		query, more string
	}{
		{[]string{"--text", "DNS cache", "--limit", "2"}, "limit=2&text=DNS+cache", `--text "DNS cache" --limit 2`},
		{[]string{"--group", "spammy-agent", "--session", "h1/bob"}, "group=spammy-agent&session=h1%2Fbob",
			"--group spammy-agent --session h1/bob"},
		{[]string{"--no-reply"}, "noReply=24h0m0s", "--no-reply"},
		{[]string{"--since", "72h", "--no-reply", "--text", "a", "--group", "my group", "--session", "bob", "--before", "50"},
			"before=50&group=my+group&noReply=72h0m0s&session=bob&text=a",
			`--no-reply --since 72h --text a --group "my group" --session bob`},
	} {
		r := runCLI("", personEnv, append([]string{"threads"}, c.args...)...)
		if r.code != exitOK || !strings.Contains(r.stdout, "\nmore: agentbus threads "+c.more+" --before 42\n") {
			t.Errorf("%v = %+v, want more: with %s", c.args, r, c.more)
		}
		if q := d.queries[len(d.queries)-1]; q != "GET /v1/threads?"+c.query {
			t.Errorf("%v: query = %q, want %q", c.args, q, c.query)
		}
	}
	for _, args := range [][]string{
		{"--text", ""},
		{"--group", ""},
		{"--no-reply", "--since", "0s"},
		{"--since", "24h", "--text", "x"},
		{"--failed", "--text", "x"},
		{"--failed", "--group", "x"},
		{"--failed", "--no-reply"},
		{"--follow", "--text", "x"},
		{"--follow", "--group", "x"},
		{"--follow", "--no-reply"},
	} {
		if r := runCLI("", personEnv, append([]string{"threads"}, args...)...); r.code != exitUsage {
			t.Errorf("%v = %+v, want usage", args, r)
		}
	}

	// Each thread with no reply says how its newest message fared.
	srv := httptest.NewServer(&failedDaemon{page: wire.ThreadPage{Threads: []wire.Thread{{ID: "t1", A: alice, B: bob, Messages: 1,
		Last: wire.Message{FromTitle: "alice", Text: "hi", State: wire.StateFailed, Reason: "no\tpane\n", Sent: sent}}}}})
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	if r := runCLI("", personEnv, "threads", "--no-reply"); r.code != exitOK ||
		r.stdout != "t1  "+when+"  host1/alice ↔ host2/bob  1    failed: no pane  alice: hi\n" {
		t.Errorf("threads --no-reply = %+v", r)
	}
}

func TestQuote(t *testing.T) {
	for _, c := range []struct{ arg, linux, windows string }{
		{"host1/bob", "host1/bob", "host1/bob"},
		{"DNS cache", `"DNS cache"`, `"DNS cache"`},
		{"it's", `"it's"`, `"it's"`},
		{"a;b", `"a;b"`, `"a;b"`},
		{"100%", `'100%'`, `'100%'`},
		{`say "$HOME", it's`, `'say "$HOME", it'\''s'`, `'say "$HOME", it''s'`},
	} {
		if got := quote(c.arg, "linux"); got != c.linux {
			t.Errorf("%s on Linux = %s, want %s", c.arg, got, c.linux)
		}
		if got := quote(c.arg, "windows"); got != c.windows {
			t.Errorf("%s on Windows = %s, want %s", c.arg, got, c.windows)
		}
	}
}

func TestThreadsQueued(t *testing.T) {
	entry := func(id string, m wire.Message, age time.Duration, to wire.Session) wire.Thread {
		m.ToHost, m.ToTitle, m.State, m.Sent = "host2", "bob", wire.StateQueued, sent
		return wire.Thread{ID: id, A: alice, B: bob, Messages: 4, Last: m, Queued: &wire.Queued{AgeSeconds: age.Seconds(), Recipient: to}}
	}
	fromAlice := wire.Message{ID: "m1", FromHost: "host1", FromTitle: "alice", Text: "are you\nthere"}
	withdrawing := fromAlice
	withdrawing.Withdrawing = true
	d := &failedDaemon{page: wire.ThreadPage{Threads: []wire.Thread{
		entry("t1", fromAlice, 74*time.Hour+5*time.Minute, wire.Session{Status: wire.StatusBusy, Waiting: true}),
		entry("t2", wire.Message{ID: "p", FromTitle: wire.Person, Person: true, Text: "hi"}, 2*time.Hour, wire.Session{Status: wire.StatusBusy}),
		entry("t3", withdrawing, 12*time.Minute, wire.Session{Status: wire.StatusIdle, Unheard: true, LastSeen: brokerStart}),
		entry("t4", fromAlice, 40*time.Second, wire.Session{Status: wire.StatusIdle}),
		entry("t5", fromAlice, 0, wire.Session{Status: wire.StatusGone}),
	}, Next: "42"}}
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })

	r := runCLI("", personEnv, "threads", "--queued", "--session", "bob", "--limit", "5", "--before", "7")
	if r.code != exitOK {
		t.Fatalf("threads --queued = %+v", r)
	}
	when, seen := sent.Local().Format("2006-01-02 15:04"), brokerStart.Local().Format("2006-01-02 15:04")
	want := [][]string{
		{"t1", when, "3d2h", "host1/alice → host2/bob", "waiting on a person", "are you…"},
		{"t2", when, "2h0m", "person → host2/bob", "busy", "hi"},
		{"t3", when, "12m", "host1/alice → host2/bob", "idle, not heard from since " + seen + ", withdrawal asked for", "are you…"},
		{"t4", when, "40s", "host1/alice → host2/bob", "idle", "are you…"},
		{"t5", when, "0s", "host1/alice → host2/bob", "ended", "are you…"},
		{"more: agentbus threads --queued --session bob --limit 5 --before 42"},
	}
	lines := strings.Split(strings.TrimSuffix(r.stdout, "\n"), "\n")
	if len(lines) != len(want) {
		t.Fatalf("threads --queued printed %d lines, want %d:\n%s", len(lines), len(want), r.stdout)
	}
	columns := regexp.MustCompile(` {2,}`)
	for i, line := range lines {
		if got := columns.Split(line, -1); !slices.Equal(got, want[i]) {
			t.Errorf("line %d = %q, want %q", i, got, want[i])
		}
	}
	if q := d.queries[len(d.queries)-1]; q != "before=7&limit=5&queued=true&session=bob" {
		t.Errorf("query = %q", q)
	}

	r = runCLI("", personEnv, "threads", "--queued", "--json")
	var page wire.ThreadPage
	if err := json.Unmarshal([]byte(r.stdout), &page); err != nil || r.code != exitOK || len(page.Threads) != 5 || page.Next != "42" ||
		page.Threads[0].Queued == nil || page.Threads[0].Queued.AgeSeconds != (74*time.Hour+5*time.Minute).Seconds() || !page.Threads[0].Queued.Recipient.Waiting {
		t.Errorf("threads --queued --json = %+v, %v", r, err)
	}

	d.page = wire.ThreadPage{Threads: []wire.Thread{}}
	if r := runCLI("", personEnv, "threads", "--queued"); r.code != exitOK || r.stdout != "(No messages waiting)\n" {
		t.Errorf("threads --queued with none = %+v", r)
	}
	for _, args := range [][]string{{"--since", "24h"}, {"--failed"}, {"--follow"}, {"--no-reply"}, {"--text", "x"}, {"--group", "x"}} {
		if r := runCLI("", personEnv, append([]string{"threads", "--queued"}, args...)...); r.code != exitUsage {
			t.Errorf("--queued %v = %+v, want usage", args, r)
		}
	}
}

// Against a daemon too old for --queued, the command says the daemon is what to update; a daemon
// says the same of its broker.
func TestThreadsQueuedFromADaemonTooOld(t *testing.T) {
	older := shifted(0, -1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/config" {
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: older, Host: "host1"})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(protocolRefusal(wire.ProtocolVersion, older))
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	if r := runCLI("", personEnv, "threads", "--queued"); r.code != exitRefused || !strings.Contains(r.stderr, "the daemon speaks protocol "+older) ||
		!strings.Contains(r.stderr, "update what runs the daemon") {
		t.Errorf("threads --queued = %+v, want it to say to update the daemon", r)
	}
}
