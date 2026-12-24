package broker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// found is the IDs of the threads f lists, over as many pages of limit as there are.
func found(t *testing.T, s *Store, f wire.ThreadFilter, limit int) []string {
	t.Helper()
	ids := []string{}
	before := ""
	for {
		page, err := s.threads(context.Background(), f, before, limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, th := range page.Threads {
			ids = append(ids, th.ID)
		}
		if before = page.Next; before == "" {
			return ids
		}
	}
}

func TestThreadsWithText(t *testing.T) {
	s := threeSessions(t)
	ab := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "the DNS cache is 100% stale"}).Thread
	send(t, s, "b", wire.SendRequest{ID: "m2", Thread: ab, Text: "flushed"})
	ac := send(t, s, "a", wire.SendRequest{ID: "m3", To: "carol", Text: `dns_cache in C:\tmp, 100 left, CAFÉ`}).Thread
	bc := send(t, s, "b", wire.SendRequest{ID: "m4", To: "carol", Text: "unrelated"}).Thread
	if _, err := s.post(context.Background(), bc, wire.PersonPost{ID: "p", To: "carol", Text: "from a person"}); err != nil {
		t.Fatal(err)
	}

	for text, want := range map[string][]string{
		"dns":           {ac, ab},
		"DNS cache":     {ab}, // not its thread's newest message
		"100%":          {ab},
		"dns_cache":     {ac},
		`c:\TMP`:        {ac},
		`\`:             {ac},
		"café":          {}, // É isn't ASCII
		"cafÉ":          {ac},
		"from a person": {bc},
		"' OR 1=1 --":   {},
	} {
		if got := found(t, s, wire.ThreadFilter{Text: text}, 0); !slices.Equal(got, want) {
			t.Errorf("text %q = %v, want %v", text, got, want)
		}
	}
	if got := found(t, s, wire.ThreadFilter{Text: "dns"}, 1); !slices.Equal(got, []string{ac, ab}) {
		t.Errorf("paged = %v, want %s then %s", got, ac, ab)
	}
	if got := found(t, s, wire.ThreadFilter{Text: "dns", Session: "bob"}, 0); !slices.Equal(got, []string{ab}) {
		t.Errorf("bob's = %v, want %s", got, ab)
	}

	if got := found(t, s, wire.ThreadFilter{Text: strings.Repeat("%", wire.MaxSearch)}, 0); len(got) != 0 {
		t.Errorf("the longest text = %v, want none", got)
	}
	for _, text := range []string{strings.Repeat("x", wire.MaxSearch+1), "a\x00b", "\xff"} {
		if _, err := s.threads(context.Background(), wire.ThreadFilter{Text: text}, "", 0); code(t, err) != wire.ErrBadRequest {
			t.Errorf("text %.10q of %d bytes: %v, want bad_request", text, len(text), err)
		}
	}
}

func TestThreadsInGroup(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	sync := func(host string, reports ...wire.Report) {
		t.Helper()
		for i := range reports {
			reports[i].Harness, reports[i].Status = wire.HarnessClaude, wire.StatusIdle
		}
		if err := s.syncHost(ctx, host, reports); err != nil {
			t.Fatal(err)
		}
	}
	sync("h1", seat("a", "alice", "red"), seat("b", "bob", "blue"))
	sync("h2", seat("c", "carol", "red"), seat("d", "dave", ""))
	ab := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "x"}).Thread
	cd := send(t, s, "c", wire.SendRequest{ID: "m2", To: "dave", Text: "x"}).Thread
	bd := send(t, s, "b", wire.SendRequest{ID: "m3", To: "dave", Text: "x"}).Thread

	check := func(when, group string, want ...string) {
		t.Helper()
		if got := found(t, s, wire.ThreadFilter{Group: group}, 0); !slices.Equal(got, want) {
			t.Errorf("%s, group %q = %v, want %v", when, group, got, want)
		}
	}
	check("at first", "red", cd, ab)
	check("at first", "blue", bd, ab)
	check("at first", "Red")
	end(t, s, "h2", "c")
	check("once carol ended", "red", cd, ab)
	sync("h1", seat("a", "alice", "blue"), seat("b", "bob", "blue"))
	check("once alice moved", "red", cd)
	check("once alice moved", "blue", bd, ab)
}

// The no-reply list is exactly the threads stats counts as having none, over the same period.
func TestThreadsWithNoReplyAreWhatStatsCounts(t *testing.T) {
	s := threeSessions(t)
	ctx := context.Background()
	s.SetLimits(Limits{SenderPerMinute: 100, PairPerMinute: 100})
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	start := func(when time.Duration, id, from, to string) string {
		t.Helper()
		return sendAt(t, s, base.Add(when), from, wire.SendRequest{ID: id, To: to, Text: id}).Thread
	}
	reply := func(when time.Duration, id, from, thread string) {
		t.Helper()
		sendAt(t, s, base.Add(when), from, wire.SendRequest{ID: id, Thread: thread, Text: id})
	}

	old := start(-48*time.Hour, "old", "a", "bob")
	reply(time.Minute, "old-more", "a", old) // active in the period, but started before it
	replied := start(2*time.Minute, "replied", "a", "bob")
	reply(3*time.Minute, "reply", "b", replied)
	queued := start(4*time.Minute, "queued", "a", "carol")
	nudged := start(5*time.Minute, "nudged", "b", "carol")
	reply(6*time.Minute, "nudge", "b", nudged) // the asker's own second message is no reply
	posted := start(7*time.Minute, "posted", "c", "alice")
	at(t, base.Add(8*time.Minute))
	if _, err := s.post(ctx, posted, wire.PersonPost{ID: "p", To: "alice", Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	failed := start(9*time.Minute, "failed", "a", "bob")
	if err := s.setState(ctx, "failed", wire.StateFailed, "no pane"); err != nil {
		t.Fatal(err)
	}
	muted := start(10*time.Minute, "muted", "b", "alice")
	if err := s.mute(ctx, wire.Mute{Thread: muted, Muted: true}); err != nil {
		t.Fatal(err)
	}

	now := base.Add(time.Hour)
	for _, c := range []struct {
		period, keep time.Duration
		want         []string
	}{
		{24 * time.Hour, 0, []string{muted, failed, posted, nudged, queued}},
		{54 * time.Minute, 0, []string{muted, failed, posted}},
		{72 * time.Hour, 0, []string{muted, failed, posted, nudged, queued, old}},
		// Not from before what the broker keeps.
		{72 * time.Hour, 30 * time.Hour, []string{muted, failed, posted, nudged, queued}},
		{time.Minute, 0, []string{}},
	} {
		s.SetRetention(c.keep)
		st := stats(t, s, now, c.period)
		for _, limit := range []int{0, 2} {
			got := found(t, s, wire.ThreadFilter{NoReply: c.period}, limit)
			if len(got) != st.Asks.Unanswered {
				t.Errorf("%s: %d listed, but stats counts %d", c.period, len(got), st.Asks.Unanswered)
			}
			slices.Sort(got)
			want := slices.Sorted(slices.Values(c.want))
			if !slices.Equal(got, want) {
				t.Errorf("%s, by %d = %v, want %v", c.period, limit, got, want)
			}
		}
	}
	s.SetRetention(0)

	page, err := s.threads(ctx, wire.ThreadFilter{NoReply: 24 * time.Hour, Text: "FAIL", Session: "alice"}, "", 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != failed || page.Threads[0].Last.State != wire.StateFailed {
		t.Errorf("combined = %+v, %v, want only the failed one with its state", page.Threads, err)
	}
}

func TestFindRoute(t *testing.T) {
	_, b := newServer(t)
	ctx := context.Background()
	m, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "50% & rising"})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		f    wire.ThreadFilter
		want int
	}{
		{wire.ThreadFilter{Text: "% & R"}, 1},
		{wire.ThreadFilter{Text: "51%"}, 0},
		{wire.ThreadFilter{NoReply: time.Hour, Session: "bob"}, 1},
		{wire.ThreadFilter{Group: "no such group"}, 0},
	} {
		page, err := b.FindThreads(ctx, c.f, "", 0)
		if err != nil || len(page.Threads) != c.want || c.want == 1 && page.Threads[0].ID != m.Thread {
			t.Errorf("%+v = %+v, %v, want %d", c.f, page, err, c.want)
		}
	}
	for _, f := range []wire.ThreadFilter{{Text: strings.Repeat("x", wire.MaxSearch+1)}, {NoReply: -time.Hour}} {
		var we *wire.Error
		if _, err := b.FindThreads(ctx, f, "", 0); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
			t.Errorf("%.40v: %v, want bad_request", f, err)
		}
	}
}

// A failed list takes no filter but session, and says so rather than leaving one out.
func TestFailedRefusesFilters(t *testing.T) {
	h := NewServer(open(t)).Handler()
	for _, q := range []string{"text=x", "group=x", "noReply=1h"} {
		r := httptest.NewRequest(http.MethodGet, "/v1/threads?failed=24h&"+q, nil)
		r.Header.Set(wire.ProtocolHeader, wire.ProtocolVersion)
		w := httptest.NewRecorder()
		if h.ServeHTTP(w, r); w.Code != http.StatusBadRequest {
			t.Errorf("failed with %s = %d %s, want 400", q, w.Code, w.Body)
		}
	}
}
