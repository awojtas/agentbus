package broker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v2/wire"
)

// sendAt sends req from from as if at when.
func sendAt(t *testing.T, s *Store, when time.Time, from string, req wire.SendRequest) wire.Message {
	t.Helper()
	at(t, when)
	return send(t, s, from, req)
}

func deliver(t *testing.T, s *Store, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := s.setState(context.Background(), id, wire.StateDelivered, ""); err != nil {
			t.Fatal(err)
		}
	}
}

func stats(t *testing.T, s *Store, until time.Time, period time.Duration) wire.Stats {
	t.Helper()
	at(t, until)
	st, err := s.Stats(context.Background(), until.Add(-period))
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// The issue's example: three asks in the period, two answered after 10s and 30s, one still queued.
func TestStatsCountsAsksRepliesAndStates(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")
	register(t, s, "host2", "c", "gamma")
	register(t, s, "host2", "d", "delta")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	// Before the period: an ask and its reply, which aren't counted.
	old := sendAt(t, s, base.Add(-48*time.Hour), "a", wire.SendRequest{ID: "old", To: "beta", Text: "old ask"})
	sendAt(t, s, base.Add(-48*time.Hour+time.Second), "b", wire.SendRequest{ID: "old-r", Thread: old.Thread, Text: "old reply"})

	one := sendAt(t, s, base, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "one"})
	sendAt(t, s, base.Add(10*time.Second), "b", wire.SendRequest{ID: "r1", Thread: one.Thread, Text: "re one"})
	two := sendAt(t, s, base.Add(time.Minute), "a", wire.SendRequest{ID: "m2", To: "gamma", Text: "two"})
	sendAt(t, s, base.Add(time.Minute+30*time.Second), "c", wire.SendRequest{ID: "r2", Thread: two.Thread, Text: "re two"})
	sendAt(t, s, base.Add(2*time.Minute), "a", wire.SendRequest{ID: "m3", To: "delta", Text: "three"})
	deliver(t, s, "old", "old-r", "m1", "r1", "m2", "r2")

	st := stats(t, s, base.Add(time.Hour), 24*time.Hour)
	want := wire.AskStats{Asked: 3, Answered: 2, Unanswered: 1, ReplyMedianSeconds: 20, ReplyP90Seconds: 30}
	if st.Asks != want {
		t.Errorf("asks = %+v, want %+v", st.Asks, want)
	}
	if want := (wire.MessageStats{Sent: 5, Delivered: 4, Queued: 1}); st.Messages != want {
		t.Errorf("messages = %+v, want %+v", st.Messages, want)
	}
	if !st.Since.Equal(base.Add(-23*time.Hour)) || !st.Until.Equal(base.Add(time.Hour)) {
		t.Errorf("period = %s to %s", st.Since, st.Until)
	}

	// A shorter period leaves out what was sent before it.
	st = stats(t, s, base.Add(time.Hour), time.Hour)
	if st.Asks != want || st.Messages.Sent != 5 {
		t.Errorf("the last hour: %+v", st)
	}
	at(t, base.Add(time.Hour))
	if all, err := s.Stats(context.Background(), time.Time{}); err != nil || all.Asks.Asked != 4 || all.Messages.Sent != 7 {
		t.Errorf("stats since the zero time = %+v, %v; want everything", all, err)
	}
	st = stats(t, s, base.Add(time.Hour), 57*time.Minute)
	if (st.Asks != wire.AskStats{}) || (st.Messages != wire.MessageStats{}) {
		t.Errorf("a period after every message: %+v", st)
	}
}

func TestStatsSortsStatesAndAPersonsPosts(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")
	register(t, s, "host2", "c", "gamma")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	held := sendAt(t, s, base, "a", wire.SendRequest{ID: "held", To: "beta", Text: "secret held text"})
	sendAt(t, s, base.Add(time.Second), "a", wire.SendRequest{ID: "failed", To: "gamma", Text: "secret failed text"})
	sendAt(t, s, base.Add(2*time.Second), "c", wire.SendRequest{ID: "unconfirmed", To: "beta", Text: "x"})
	muted := sendAt(t, s, base.Add(3*time.Second), "b", wire.SendRequest{ID: "muted", To: "gamma", Text: "x"})
	for id, st := range map[string]wire.State{"held": wire.StateHeld, "failed": wire.StateFailed, "unconfirmed": wire.StateUnconfirmed} {
		if err := s.setState(ctx, id, st, "because"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.mute(ctx, wire.Mute{Thread: muted.Thread, Muted: true}); err != nil {
		t.Fatal(err)
	}

	// A person's post isn't the recipient's reply, and isn't counted as the agents' message; the
	// recipient's reply after it is.
	at(t, base.Add(4*time.Second))
	if _, err := s.post(ctx, held.Thread, wire.PersonPost{ID: "p", Text: "secret person text"}); err != nil {
		t.Fatal(err)
	}
	st := stats(t, s, base.Add(time.Hour), 24*time.Hour)
	if st.PersonMessages != 2 || st.Asks.Answered != 0 || st.Messages.Sent != 4 {
		t.Fatalf("after a person's post to both: %+v", st)
	}
	sendAt(t, s, base.Add(time.Minute), "b", wire.SendRequest{ID: "reply", Thread: held.Thread, Text: "x"})

	st = stats(t, s, base.Add(time.Hour), 24*time.Hour)
	if want := (wire.AskStats{Asked: 4, Answered: 1, Unanswered: 3, ReplyMedianSeconds: 60, ReplyP90Seconds: 60}); st.Asks != want {
		t.Errorf("asks = %+v, want %+v", st.Asks, want)
	}
	if want := (wire.MessageStats{Sent: 5, Queued: 1, Held: 1, Unconfirmed: 1, Failed: 1, Muted: 1}); st.Messages != want {
		t.Errorf("messages = %+v, want %+v", st.Messages, want)
	}
	if st.PersonMessages != 2 {
		t.Errorf("person messages = %d, want 2", st.PersonMessages)
	}

	// The report holds counts only: no text, and no session's or thread's name.
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"secret", "alpha", "beta", "gamma", "host1", "host2", held.Thread, muted.Thread} {
		if strings.Contains(string(b), leak) {
			t.Errorf("the report holds %q: %s", leak, b)
		}
	}
}

func TestReplyPercentiles(t *testing.T) {
	for _, c := range []struct {
		secs        []float64
		median, p90 float64
	}{
		{nil, 0, 0},
		{[]float64{7}, 7, 7},
		{[]float64{30, 10}, 20, 30},
		{[]float64{5, 1, 3}, 3, 5},
		{[]float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 5.5, 9},
	} {
		var ds []time.Duration
		for _, s := range c.secs {
			ds = append(ds, time.Duration(s*float64(time.Second)))
		}
		if m, p := replyTimes(ds); m != c.median || p != c.p90 {
			t.Errorf("replyTimes(%v) = %v, %v; want %v, %v", c.secs, m, p, c.median, c.p90)
		}
	}
}

func TestStatsRoute(t *testing.T) {
	_, b := newServer(t)
	ctx := context.Background()
	if _, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	st, err := b.Stats(ctx, time.Hour)
	if err != nil || st.Asks.Asked != 1 || st.Messages.Queued != 1 || !about(st.Until.Sub(st.Since), time.Hour) {
		t.Fatalf("stats = %+v, %v", st, err)
	}
	// No period is the last day.
	if st, err := b.Stats(ctx, 0); err != nil || !about(st.Until.Sub(st.Since), 24*time.Hour) {
		t.Fatalf("stats with no period = %+v, %v", st, err)
	}
	var we *wire.Error
	if _, err := b.Stats(ctx, -time.Hour); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Errorf("a negative period: %v, want bad_request", err)
	}
}

// about reports whether d is want, give or take the moment between the route's clock reads.
func about(d, want time.Duration) bool { return d >= want && d < want+time.Second }

func TestStatsCountsASuccessorsReplyAsAnAnswer(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host2", "b1", "bob")
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ask := sendAt(t, s, start, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "which database?"})
	restart(t, s, "host2", "b1", "b2")
	sendAt(t, s, start.Add(10*time.Second), "b2", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "postgres"})

	st := stats(t, s, start.Add(time.Minute), time.Hour)
	if st.Asks.Asked != 1 || st.Asks.Answered != 1 {
		t.Fatalf("asks: %+v", st.Asks)
	}
}
