package broker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// threeSessions registers alice and bob on h1 and carol on h2.
func threeSessions(t *testing.T) *Store {
	t.Helper()
	s := open(t)
	register(t, s, "h1", "a", "alice")
	register(t, s, "h1", "b", "bob")
	register(t, s, "h2", "c", "carol")
	return s
}

func TestThreadsListNewestActivityFirst(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	ab := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "one"}).Thread
	ac := send(t, s, "a", wire.SendRequest{ID: "m2", To: "carol", Text: "two"}).Thread
	send(t, s, "b", wire.SendRequest{ID: "m3", Thread: ab, Text: "three"})

	page, err := s.threads(ctx, wire.ThreadFilter{}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Threads) != 2 || page.Threads[0].ID != ab || page.Threads[1].ID != ac || page.Next != "" {
		t.Fatalf("threads = %+v, want %s then %s and no next page", page, ab, ac)
	}
	got := page.Threads[0]
	if got.A.Title != "alice" || got.B.Title != "bob" || got.B.Host != "h1" || got.Messages != 2 ||
		got.Last.ID != "m3" || got.Last.Text != "three" {
		t.Errorf("thread = %+v", got)
	}

	// Filtered by a session, named by title, host/title or ID.
	for _, name := range []string{"carol", "h2/carol", "c"} {
		page, err := s.threads(ctx, wire.ThreadFilter{Session: name}, "", 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Threads) != 1 || page.Threads[0].ID != ac {
			t.Errorf("threads of %s = %+v, want only %s", name, page.Threads, ac)
		}
	}
	if _, err := s.threads(ctx, wire.ThreadFilter{Session: "nobody"}, "", 0); code(t, err) != wire.ErrUnknownTo {
		t.Errorf("threads of an unknown session: %v, want unknown_recipient", err)
	}
}

func TestThreadsPage(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	s.SetLimits(Limits{SenderPerMinute: 100, PairPerMinute: 100})
	var ids []string
	for i := range 5 {
		ids = append(ids, send(t, s, "a", wire.SendRequest{ID: "m" + strconv.Itoa(i), To: "bob", Text: "hi"}).Thread)
	}
	var seen []string
	before := ""
	for range 3 {
		page, err := s.threads(ctx, wire.ThreadFilter{}, before, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, th := range page.Threads {
			seen = append(seen, th.ID)
		}
		if before = page.Next; before == "" {
			break
		}
	}
	want := []string{ids[4], ids[3], ids[2], ids[1], ids[0]}
	if len(seen) != len(want) || before != "" {
		t.Fatalf("pages gave %v (next %q), want %v", seen, before, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("pages gave %v, want %v", seen, want)
		}
	}
	if _, err := s.threads(ctx, wire.ThreadFilter{}, "x", 0); code(t, err) != wire.ErrBadRequest {
		t.Errorf("a malformed before: %v, want bad_request", err)
	}
	page, err := s.threads(ctx, wire.ThreadFilter{}, "", wire.MaxThreadPage+1)
	if err != nil || len(page.Threads) != 5 {
		t.Errorf("a limit past the most: %v %v", page, err)
	}
}

func TestThreadReadsItsMessagesOldestFirst(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	th := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "one"}).Thread
	send(t, s, "b", wire.SendRequest{ID: "m2", Thread: th, Text: "two"})
	send(t, s, "a", wire.SendRequest{ID: "m3", Thread: th, Text: "three"})
	if err := s.setState(ctx, "m1", wire.StateDelivered, ""); err != nil {
		t.Fatal(err)
	}

	v, err := s.thread(ctx, th, 0)
	if err != nil {
		t.Fatal(err)
	}
	if v.Thread.ID != th || len(v.Messages) != 3 || v.Messages[0].ID != "m1" || v.Messages[2].ID != "m3" ||
		v.Messages[0].State != wire.StateDelivered || v.Messages[1].State != wire.StateQueued {
		t.Fatalf("thread = %+v", v)
	}
	// A limit keeps the newest, still oldest first.
	if v, err = s.thread(ctx, th, 2); err != nil || len(v.Messages) != 2 || v.Messages[0].ID != "m2" || v.Messages[1].ID != "m3" {
		t.Fatalf("thread limited to 2 = %+v, %v", v, err)
	}
	if _, err := s.thread(ctx, "nope", 0); code(t, err) != wire.ErrUnknownThread {
		t.Errorf("an unknown thread: %v, want unknown_thread", err)
	}
}

func TestPersonPostsToOneParticipantOrBoth(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	th := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "one"}).Thread

	msgs, err := s.post(ctx, th, wire.PersonPost{ID: "p1", To: "bob", Text: "stop"})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].ID != "p1" || !msgs[0].Person || msgs[0].From != "" || msgs[0].FromTitle != wire.Person ||
		msgs[0].To != "b" || msgs[0].Thread != th || msgs[0].State != wire.StateQueued {
		t.Fatalf("post to bob = %+v", msgs)
	}

	msgs, err = s.post(ctx, th, wire.PersonPost{ID: "p2", Text: "both of you"})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || msgs[0].ID != "p2-1" || msgs[0].To != "a" || msgs[1].ID != "p2-2" || msgs[1].To != "b" {
		t.Fatalf("post to both = %+v", msgs)
	}
	// The same ID again is the same post, not a second one.
	again, err := s.post(ctx, th, wire.PersonPost{ID: "p2", Text: "both of you"})
	if err != nil || len(again) != 2 || again[0].ID != "p2-1" {
		t.Fatalf("repeated post = %+v, %v", again, err)
	}
	v, err := s.thread(ctx, th, 0)
	if err != nil || len(v.Messages) != 4 {
		t.Fatalf("thread after posts = %+v, %v", v, err)
	}
	pending, err := s.pending(ctx, "h1")
	if err != nil || len(pending) != 4 {
		t.Errorf("pending = %+v, %v; want the posts queued with the first message", pending, err)
	}
	// A person's posts don't hold either agent to the thread's other participant: a reply still goes
	// to the other agent.
	if m := send(t, s, "b", wire.SendRequest{ID: "m2", Thread: th, Text: "ok"}); m.To != "a" {
		t.Errorf("reply after a post went to %s, want a", m.To)
	}

	for _, tc := range []struct {
		thread string
		p      wire.PersonPost
		want   wire.ErrorCode
	}{
		{th, wire.PersonPost{ID: "x1", To: "carol", Text: "hi"}, wire.ErrUnknownTo},
		{"nope", wire.PersonPost{ID: "x2", Text: "hi"}, wire.ErrUnknownThread},
		{th, wire.PersonPost{ID: "", Text: "hi"}, wire.ErrBadRequest},
		{th, wire.PersonPost{ID: "x3", Text: ""}, wire.ErrBadRequest},
		{th, wire.PersonPost{ID: "x4", Text: string(make([]byte, wire.MaxText+1))}, wire.ErrTooLarge},
		{th, wire.PersonPost{ID: "m1", To: "bob", Text: "an agent's id"}, wire.ErrBadRequest},
	} {
		if _, err := s.post(ctx, tc.thread, tc.p); code(t, err) != tc.want {
			t.Errorf("post %+v on %s: %v, want %s", tc.p, tc.thread, err, tc.want)
		}
	}
}

func TestPersonPostsSkipTheTurnCapAndRates(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	s.SetLimits(Limits{SenderPerMinute: 100, PairPerMinute: 100, ThreadTurns: 2})
	th := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "one"}).Thread
	send(t, s, "b", wire.SendRequest{ID: "m2", Thread: th, Text: "two"})
	if _, err := s.send(ctx, "a", wire.SendRequest{ID: "m3", Thread: th, Text: "three"}); code(t, err) != wire.ErrThreadTurns {
		t.Fatalf("third agent turn: %v, want thread_turn_limit", err)
	}
	for i := range 3 {
		if _, err := s.post(ctx, th, wire.PersonPost{ID: "p" + strconv.Itoa(i), To: "alice", Text: "go on"}); err != nil {
			t.Fatalf("a person's post on a capped thread: %v", err)
		}
	}
}

func TestMuteAThreadRefusesItsSends(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	th := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "one"}).Thread
	if err := s.mute(ctx, wire.Mute{Thread: th, Muted: true}); err != nil {
		t.Fatal(err)
	}
	if m, err := s.message(ctx, "m1"); err != nil || m.State != wire.StateFailed || m.Reason == "" {
		t.Errorf("a queued message on a muted thread = %+v, %v; want failed with a reason", m, err)
	}
	if _, err := s.send(ctx, "b", wire.SendRequest{ID: "m2", Thread: th, Text: "two"}); code(t, err) != wire.ErrMuted {
		t.Errorf("a reply on a muted thread: %v, want muted", err)
	}
	if _, err := s.post(ctx, th, wire.PersonPost{ID: "p1", To: "bob", Text: "still me"}); err != nil {
		t.Errorf("a person's post on a muted thread: %v", err)
	}
	// Other threads between the same sessions aren't muted.
	send(t, s, "a", wire.SendRequest{ID: "m3", To: "bob", Text: "a new thread"})
	page, err := s.threads(ctx, wire.ThreadFilter{}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, got := range page.Threads {
		if got.Muted != (got.ID == th) {
			t.Errorf("thread %s muted = %t", got.ID, got.Muted)
		}
	}

	if err := s.mute(ctx, wire.Mute{Thread: th, Muted: false}); err != nil {
		t.Fatal(err)
	}
	send(t, s, "b", wire.SendRequest{ID: "m4", Thread: th, Text: "back"})
}

func TestMuteASessionRefusesItsSendsBothWays(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	send(t, s, "c", wire.SendRequest{ID: "m1", To: "bob", Text: "for bob"})
	send(t, s, "a", wire.SendRequest{ID: "m2", To: "carol", Text: "for carol"})
	if err := s.mute(ctx, wire.Mute{Session: "h1/bob", Muted: true}); err != nil {
		t.Fatal(err)
	}
	if m, _ := s.message(ctx, "m1"); m.State != wire.StateFailed {
		t.Errorf("a queued message to a muted session is %s, want failed", m.State)
	}
	if m, _ := s.message(ctx, "m2"); m.State != wire.StateQueued {
		t.Errorf("a message between other sessions is %s, want queued", m.State)
	}
	if _, err := s.send(ctx, "b", wire.SendRequest{ID: "m3", To: "alice", Text: "x"}); code(t, err) != wire.ErrMuted {
		t.Errorf("a send from a muted session: %v, want muted", err)
	}
	if _, err := s.send(ctx, "a", wire.SendRequest{ID: "m4", To: "bob", Text: "x"}); code(t, err) != wire.ErrMuted {
		t.Errorf("a send to a muted session: %v, want muted", err)
	}
	if !listed(t, s)["b"].Muted || listed(t, s)["a"].Muted {
		t.Errorf("sessions = %+v, want only bob muted", listed(t, s))
	}
	// A report from bob's host keeps the mute.
	register(t, s, "h1", "b", "bob")
	if !listed(t, s)["b"].Muted {
		t.Error("a report unmuted bob")
	}

	for _, m := range []wire.Mute{{}, {Thread: "t", Session: "bob", Muted: true}} {
		if err := s.mute(ctx, m); code(t, err) != wire.ErrBadRequest {
			t.Errorf("mute %+v: %v, want bad_request", m, err)
		}
	}
	if err := s.mute(ctx, wire.Mute{Session: "nobody", Muted: true}); code(t, err) != wire.ErrUnknownTo {
		t.Errorf("mute an unknown session: %v, want unknown_recipient", err)
	}
	if err := s.mute(ctx, wire.Mute{Thread: "nope", Muted: true}); code(t, err) != wire.ErrUnknownThread {
		t.Errorf("mute an unknown thread: %v, want unknown_thread", err)
	}

	if err := s.mute(ctx, wire.Mute{Session: "b", Muted: false}); err != nil {
		t.Fatal(err)
	}
	send(t, s, "b", wire.SendRequest{ID: "m5", To: "alice", Text: "x"})
}

func TestThreadRoutes(t *testing.T) {
	s, b := newServer(t)
	s.pollWait = 5 * time.Second
	ctx := context.Background()
	m, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	page, err := b.Threads(ctx, "bob", "", 10)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread {
		t.Fatalf("threads = %+v, %v", page, err)
	}
	v, ver, err := b.Thread(ctx, m.Thread, 0, "")
	if err != nil || len(v.Messages) != 1 || ver == "" {
		t.Fatalf("thread = %+v %q, %v", v, ver, err)
	}

	// A read with since waits for the next change: here, a person's post.
	got := make(chan wire.ThreadView, 1)
	go func() {
		v, _, err := b.Thread(ctx, m.Thread, 0, ver)
		if err != nil {
			t.Error(err)
		}
		got <- v
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case v := <-got:
		t.Fatalf("a read with since answered before any change: %+v", v)
	default:
	}
	if _, err := b.Post(ctx, m.Thread, wire.PersonPost{ID: "p1", To: "alice", Text: "hello both"}); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-got:
		if len(v.Messages) != 2 || !v.Messages[1].Person {
			t.Fatalf("thread after a post = %+v", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a post didn't wake a read waiting on the thread")
	}

	if err := b.Mute(ctx, wire.Mute{Thread: m.Thread, Muted: true}); err != nil {
		t.Fatal(err)
	}
	var we *wire.Error
	if _, err := b.Send(ctx, wire.Post{ID: "m2", From: "b", Thread: m.Thread, Text: "x"}); !errors.As(err, &we) || we.Code != wire.ErrMuted {
		t.Fatalf("a reply on a muted thread: %v, want muted", err)
	}
	if _, err := b.Threads(ctx, "", "zzz", 0); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Errorf("a malformed before: %v, want bad_request", err)
	}
}

// A post named to a party that has ended is refused, and one to both reaches the live party, with the
// other's recorded as failed.
func TestAPersonsPostToAnEndedParty(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alice")
	register(t, s, "host2", "b1", "bob")
	th := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "which database?"}).Thread
	deliver(t, s, "m1")
	restart(t, s, "host2", "b1", "b2")

	_, err := s.post(ctx, th, wire.PersonPost{ID: "p1", To: "bob", Text: "use postgres"})
	if we := refusal(t, err, wire.ErrEnded); len(we.Candidates) != 1 || we.Candidates[0].ID != "b2" {
		t.Fatalf("candidates %+v, want b2", we.Candidates)
	}
	_, err = s.post(ctx, th, wire.PersonPost{ID: "p2", To: "b2", Text: "use postgres"})
	refusal(t, err, wire.ErrUnknownTo)

	msgs, err := s.post(ctx, th, wire.PersonPost{ID: "p3", Text: "stop"})
	if err != nil || len(msgs) != 2 || msgs[0].To != "a" || msgs[0].State != wire.StateQueued ||
		msgs[1].To != "b1" || msgs[1].State != wire.StateFailed || msgs[1].Reason != "the session has ended" {
		t.Fatalf("post to both: %+v, %v", msgs, err)
	}
	if p, err := s.pending(ctx, "host2"); err != nil || len(p) != 0 {
		t.Fatalf("pending: %+v, %v", p, err)
	}

	end(t, s, "host1", "a")
	_, err = s.post(ctx, th, wire.PersonPost{ID: "p4", Text: "stop"})
	refusal(t, err, wire.ErrEnded)
	// A post already made is still the same post once its parties have ended.
	if again, err := s.post(ctx, th, wire.PersonPost{ID: "p3", Text: "stop"}); err != nil || len(again) != 2 {
		t.Fatalf("repeated post: %+v, %v", again, err)
	}
}

// Named by title or host/title, a session that has restarted is every session it has been: their
// threads together. Only another host's session of that title makes the name ambiguous.
func TestThreadsByTitleFollowARestart(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alice")
	register(t, s, "host2", "b1", "bob")
	before := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "which database?"}).Thread
	restart(t, s, "host2", "b1", "b2")
	after := send(t, s, "b2", wire.SendRequest{ID: "m2", To: "alice", Text: "back"}).Thread

	for _, name := range []string{"bob", "host2/bob"} {
		page, err := s.threads(ctx, wire.ThreadFilter{Session: name}, "", 0)
		if err != nil {
			t.Fatalf("threads of %s: %v", name, err)
		}
		if len(page.Threads) != 2 || page.Threads[0].ID != after || page.Threads[1].ID != before {
			t.Errorf("threads of %s = %+v, want %s then %s", name, page.Threads, after, before)
		}
	}
	// An ID is still the one session.
	if page, err := s.threads(ctx, wire.ThreadFilter{Session: "b1"}, "", 0); err != nil || len(page.Threads) != 1 || page.Threads[0].ID != before {
		t.Errorf("threads of b1 = %+v, %v, want only %s", page, err, before)
	}

	register(t, s, "host3", "b3", "bob")
	_, err := s.threads(ctx, wire.ThreadFilter{Session: "bob"}, "", 0)
	var e *wire.Error
	if !errors.As(err, &e) || e.Code != wire.ErrAmbiguous || len(e.Candidates) != 3 {
		t.Errorf("threads of bob on two hosts: %v, want ambiguous_title with every candidate", err)
	}
	if page, err := s.threads(ctx, wire.ThreadFilter{Session: "host2/bob"}, "", 0); err != nil || len(page.Threads) != 2 {
		t.Errorf("threads of host2/bob beside host3's: %+v, %v", page, err)
	}
}

// A mute follows a session across a restart or /clear: by title or host/title it acts on every
// session the title has been on its host, and a session that takes an ended one's place starts as
// muted as it was.
func TestAMuteFollowsTheSession(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alice")
	register(t, s, "host2", "b1", "bob")
	if err := s.mute(ctx, wire.Mute{Session: "bob", Muted: true}); err != nil {
		t.Fatal(err)
	}
	restart(t, s, "host2", "b1", "b2")
	if !listed(t, s)["b2"].Muted {
		t.Fatal("a mute didn't follow bob across a restart")
	}
	if _, err := s.send(ctx, "b2", wire.SendRequest{ID: "m1", To: "alice", Text: "x"}); code(t, err) != wire.ErrMuted {
		t.Errorf("a send from the restarted bob: %v, want muted", err)
	}
	if _, err := s.send(ctx, "a", wire.SendRequest{ID: "m2", To: "bob", Text: "x"}); code(t, err) != wire.ErrMuted {
		t.Errorf("a send to the restarted bob: %v, want muted", err)
	}

	for _, name := range []string{"bob", "host2/bob"} {
		if err := s.mute(ctx, wire.Mute{Session: name, Muted: false}); err != nil {
			t.Fatalf("unmute %s after a restart: %v", name, err)
		}
		if all := listed(t, s); all["b1"].Muted || all["b2"].Muted {
			t.Errorf("unmute %s left bob muted: %+v", name, all)
		}
		send(t, s, "b2", wire.SendRequest{ID: "from-" + name, To: "alice", Text: "x"})
		if err := s.mute(ctx, wire.Mute{Session: name, Muted: true}); err != nil {
			t.Fatalf("mute %s after a restart: %v", name, err)
		}
		if all := listed(t, s); !all["b1"].Muted || !all["b2"].Muted {
			t.Errorf("mute %s didn't mute all of bob: %+v", name, all)
		}
	}

	// Unmuting the live session by ID lets it through, and the session that restarts it starts unmuted.
	if err := s.mute(ctx, wire.Mute{Session: "b2", Muted: false}); err != nil {
		t.Fatal(err)
	}
	send(t, s, "b2", wire.SendRequest{ID: "m3", To: "alice", Text: "x"})
	restart(t, s, "host2", "b2", "b3")
	send(t, s, "b3", wire.SendRequest{ID: "m4", To: "alice", Text: "x"})
	// Muting one by ID mutes that session, and the session that takes its place.
	if err := s.mute(ctx, wire.Mute{Session: "b3", Muted: true}); err != nil {
		t.Fatal(err)
	}
	if all := listed(t, s); all["b1"].Muted != true || all["b2"].Muted || !all["b3"].Muted {
		t.Errorf("mute b3 by ID: %+v, want b3 muted and b2 not", all)
	}
	restart(t, s, "host2", "b3", "b4")
	if !listed(t, s)["b4"].Muted {
		t.Error("a mute by ID didn't follow the session across a restart")
	}
	// A new title on the host, or the same title on another, doesn't inherit it.
	register(t, s, "host2", "d", "dave")
	if listed(t, s)["d"].Muted {
		t.Error("a session of another title started muted")
	}

	register(t, s, "host3", "x", "bob")
	if listed(t, s)["x"].Muted {
		t.Error("another host's bob started muted")
	}
	var e *wire.Error
	if err := s.mute(ctx, wire.Mute{Session: "bob", Muted: false}); !errors.As(err, &e) || e.Code != wire.ErrAmbiguous {
		t.Errorf("unmute bob on two hosts: %v, want ambiguous_title", err)
	}
	if err := s.mute(ctx, wire.Mute{Session: "host2/bob", Muted: false}); err != nil {
		t.Errorf("unmute host2/bob beside host3's: %v", err)
	}
	if listed(t, s)["b4"].Muted || listed(t, s)["x"].Muted {
		t.Error("unmute host2/bob: want b4 unmuted and host3's bob untouched")
	}
}

// The failed list is what stats counts as failed, one entry per message, newest first, its thread's
// Last being that message even when the thread has moved on.
func TestFailedListsEachFailedMessage(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	s.SetLimits(Limits{SenderPerMinute: 100, PairPerMinute: 100})
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	fail := func(id, reason string) {
		t.Helper()
		if err := s.setState(ctx, id, wire.StateFailed, reason); err != nil {
			t.Fatal(err)
		}
	}

	old := sendAt(t, s, base.Add(-48*time.Hour), "a", wire.SendRequest{ID: "old", To: "carol", Text: "too long ago"})
	fail("old", "gone then")
	ab := sendAt(t, s, base, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "one"}).Thread
	fail("m1", "the session isn't registered on h1")
	// The thread moves on: its failed message isn't its newest.
	sendAt(t, s, base.Add(time.Minute), "b", wire.SendRequest{ID: "m2", Thread: ab, Text: "two"})
	ac := sendAt(t, s, base.Add(2*time.Minute), "a", wire.SendRequest{ID: "m3", To: "carol", Text: "three"}).Thread
	deliver(t, s, "m3")
	sendAt(t, s, base.Add(3*time.Minute), "c", wire.SendRequest{ID: "m4", Thread: ac, Text: "four"})
	fail("m4", "no pane")
	sendAt(t, s, base.Add(4*time.Minute), "a", wire.SendRequest{ID: "m5", Thread: ab, Text: "five"})
	fail("m5", "timed out")
	// Neither a message failed by a mute nor a person's post counts, as in stats.
	muted := sendAt(t, s, base.Add(5*time.Minute), "b", wire.SendRequest{ID: "m6", To: "carol", Text: "six"}).Thread
	if err := s.mute(ctx, wire.Mute{Thread: muted, Muted: true}); err != nil {
		t.Fatal(err)
	}
	at(t, base.Add(6*time.Minute))
	if _, err := s.post(ctx, ac, wire.PersonPost{ID: "p", To: "alice", Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	fail("p", "no pane")
	// A thread with no failed message isn't listed.
	sendAt(t, s, base.Add(7*time.Minute), "b", wire.SendRequest{ID: "m7", To: "carol", Text: "fine"})

	at(t, base.Add(time.Hour))
	list := func(session, before string, limit int) wire.ThreadPage {
		t.Helper()
		page, err := s.failed(ctx, session, before, base.Add(-24*time.Hour), limit)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	page := list("", "", 0)
	var got []string
	for _, th := range page.Threads {
		got = append(got, th.ID+"/"+th.Last.ID)
	}
	if want := []string{ab + "/m5", ac + "/m4", ab + "/m1"}; !slices.Equal(got, want) || page.Next != "" {
		t.Fatalf("failed = %v (next %q), want %v", got, page.Next, want)
	}
	first := page.Threads[2]
	if first.Last.State != wire.StateFailed || first.Last.Reason != "the session isn't registered on h1" ||
		first.Last.FromTitle != "alice" || first.Last.ToTitle != "bob" || !first.Last.Sent.Equal(base) ||
		first.Messages != 3 || first.A.Title != "alice" || first.B.Title != "bob" {
		t.Errorf("m1's entry = %+v", first)
	}
	if page := list("carol", "", 0); len(page.Threads) != 1 || page.Threads[0].Last.ID != "m4" {
		t.Errorf("carol's failed = %+v, want only m4", page.Threads)
	}
	if page, err := s.failed(ctx, "", "", base.Add(-72*time.Hour), 0); err != nil || len(page.Threads) != 4 || page.Threads[3].ID != old.Thread {
		t.Errorf("failed over 72h = %+v, %v, want the old one too", page.Threads, err)
	}
	// Not from before what the broker keeps, as stats doesn't count it.
	s.SetRetention(30 * time.Hour)
	if page, err := s.failed(ctx, "", "", base.Add(-72*time.Hour), 0); err != nil || len(page.Threads) != 3 {
		t.Errorf("failed over 72h keeping 30h = %+v, %v, want the old one left out", page.Threads, err)
	}
	s.SetRetention(0)

	// Paged.
	page = list("", "", 2)
	if len(page.Threads) != 2 || page.Next == "" {
		t.Fatalf("a page of 2 = %+v", page)
	}
	if rest := list("", page.Next, 2); len(rest.Threads) != 1 || rest.Threads[0].Last.ID != "m1" || rest.Next != "" {
		t.Errorf("the page after = %+v", rest)
	}
	if _, err := s.failed(ctx, "", "x", base, 0); code(t, err) != wire.ErrBadRequest {
		t.Errorf("a malformed before: %v, want bad_request", err)
	}
	if _, err := s.failed(ctx, "nobody", "", base, 0); code(t, err) != wire.ErrUnknownTo {
		t.Errorf("an unknown session: %v, want unknown_recipient", err)
	}
}

func TestFailedRoute(t *testing.T) {
	s, b := newServer(t)
	ctx := context.Background()
	m, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(ctx, wire.Post{ID: "m2", From: "b", Thread: m.Thread, Text: "back"}); err != nil {
		t.Fatal(err)
	}
	if err := s.store.setState(ctx, "m1", wire.StateFailed, "no pane"); err != nil {
		t.Fatal(err)
	}
	page, err := b.FailedThreads(ctx, "", "", time.Hour, 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread || page.Threads[0].Last.ID != "m1" ||
		page.Threads[0].Last.Reason != "no pane" {
		t.Fatalf("failed = %+v, %v", page, err)
	}
	// No period is the same day stats takes.
	if page, err := b.FailedThreads(ctx, "bob", "", 0, 0); err != nil || len(page.Threads) != 1 {
		t.Fatalf("failed with no period = %+v, %v", page, err)
	}
	var we *wire.Error
	if _, err := b.FailedThreads(ctx, "", "", -time.Hour, 0); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Errorf("a negative period: %v, want bad_request", err)
	}
}

// The queued list is every message still waiting, a person's too, oldest first, each with how long it
// has waited and what its recipient is doing.
func TestQueuedListsEachWaitingMessage(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	s.SetLimits(Limits{SenderPerMinute: 100, PairPerMinute: 100})
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	ab := sendAt(t, s, base, "a", wire.SendRequest{ID: "stuck", To: "bob", Text: "one"}).Thread
	// The thread moves on: its waiting message isn't its newest.
	sendAt(t, s, base.Add(time.Minute), "b", wire.SendRequest{ID: "delivered", Thread: ab, Text: "two"})
	deliver(t, s, "delivered")
	ac := sendAt(t, s, base.Add(2*time.Minute), "a", wire.SendRequest{ID: "behind", To: "carol", Text: "three"}).Thread
	for id, state := range map[string]wire.State{"failed": wire.StateFailed, "withdrawn": wire.StateWithdrawn, "held": wire.StateHeld} {
		sendAt(t, s, base.Add(3*time.Minute), "a", wire.SendRequest{ID: id, Thread: ac, Text: id})
		if err := s.setState(ctx, id, state, ""); err != nil {
			t.Fatal(err)
		}
	}
	at(t, base.Add(4*time.Minute))
	if _, err := s.post(ctx, ac, wire.PersonPost{ID: "post", To: "carol", Text: "hello"}); err != nil {
		t.Fatal(err)
	}

	// Three days on, bob is stopped on a person and carol's workstation has gone quiet.
	end := base.Add(72 * time.Hour)
	at(t, end)
	if err := s.syncHost(ctx, "h1", []wire.Report{
		{ID: "a", Title: "alice", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "b", Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusBusy, Waiting: true},
	}); err != nil {
		t.Fatal(err)
	}
	// What is waiting isn't removed, or left out, for being older than the broker keeps.
	s.SetRetention(time.Hour)

	list := func(session, before string, limit int) wire.ThreadPage {
		t.Helper()
		page, err := s.queued(ctx, session, before, limit)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	ids := func(page wire.ThreadPage) []string {
		var out []string
		for _, th := range page.Threads {
			out = append(out, th.ID+"/"+th.Last.ID)
		}
		return out
	}
	page := list("", "", 0)
	if want := []string{ab + "/stuck", ac + "/behind", ac + "/post"}; !slices.Equal(ids(page), want) || page.Next != "" {
		t.Fatalf("queued = %v (next %q), want %v", ids(page), page.Next, want)
	}
	stuck, behind := page.Threads[0].Queued, page.Threads[1].Queued
	if stuck.AgeSeconds != (72*time.Hour).Seconds() || stuck.Recipient.ID != "b" || stuck.Recipient.Status != wire.StatusBusy ||
		!stuck.Recipient.Waiting || stuck.Recipient.Unheard {
		t.Errorf("stuck = %+v, want 72h old, for bob, waiting on a person", stuck)
	}
	if behind.AgeSeconds != (72*time.Hour-2*time.Minute).Seconds() || behind.Recipient.ID != "c" || !behind.Recipient.Unheard {
		t.Errorf("behind = %+v, want 71h58m old, for carol, not heard from", behind)
	}

	if got := ids(list("bob", "", 0)); !slices.Equal(got, []string{ab + "/stuck"}) {
		t.Errorf("bob's queued = %v, want only stuck", got)
	}

	first := list("", "", 2)
	if want := []string{ab + "/stuck", ac + "/behind"}; !slices.Equal(ids(first), want) || first.Next == "" {
		t.Fatalf("a page of 2 = %v (next %q), want %v and a next", ids(first), first.Next, want)
	}
	// Delivered between the pages, a message already listed doesn't move the next one.
	deliver(t, s, "stuck")
	if rest := list("", first.Next, 2); !slices.Equal(ids(rest), []string{ac + "/post"}) || rest.Next != "" {
		t.Errorf("the page after = %v (next %q), want only the post", ids(rest), rest.Next)
	}

	if _, err := s.queued(ctx, "", "x", 0); code(t, err) != wire.ErrBadRequest {
		t.Errorf("a malformed before: %v, want bad_request", err)
	}
	if _, err := s.queued(ctx, "nobody", "", 0); code(t, err) != wire.ErrUnknownTo {
		t.Errorf("an unknown session: %v, want unknown_recipient", err)
	}
}

func TestQueuedRoute(t *testing.T) {
	s, b := newServer(t)
	ctx := context.Background()
	if page, err := b.QueuedThreads(ctx, "", "", 0); err != nil || len(page.Threads) != 0 {
		t.Fatalf("queued with none = %+v, %v", page, err)
	}
	m := sendQueued(t, b)
	page, err := b.QueuedThreads(ctx, "bob", "", 5)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread || page.Threads[0].Last.ID != "m1" ||
		page.Threads[0].Queued.Recipient.Title != "bob" {
		t.Fatalf("queued = %+v, %v", page, err)
	}
	for _, q := range []string{"queued=true&text=x", "queued=true&group=x", "queued=true&noReply=1h", "queued=true&failed=24h", "queued=yes"} {
		r := httptest.NewRequest(http.MethodGet, "/v1/threads?"+q, nil)
		r.Header.Set(wire.ProtocolHeader, wire.ProtocolVersion)
		w := httptest.NewRecorder()
		if s.Handler().ServeHTTP(w, r); w.Code != http.StatusBadRequest {
			t.Errorf("%s = %d %s, want 400", q, w.Code, w.Body)
		}
	}
}
