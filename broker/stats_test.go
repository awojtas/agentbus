package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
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

// deliverAt records id as delivered as if at when.
func deliverAt(t *testing.T, s *Store, when time.Time, id string) {
	t.Helper()
	at(t, when)
	deliver(t, s, id)
}

func TestStatsReportsHowLongMessagesWaited(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	// Nothing delivered: reported, with no figures.
	first := sendAt(t, s, base, "a", wire.SendRequest{ID: "queued", To: "beta", Text: "x"})
	st := stats(t, s, base.Add(time.Minute), time.Hour)
	if st.Delivery == nil || *st.Delivery != (wire.DeliveryStats{}) {
		t.Fatalf("nothing delivered: delivery = %+v, want it empty", st.Delivery)
	}
	if b, err := json.Marshal(st.Delivery); err != nil || string(b) != "{}" {
		t.Errorf("nothing delivered: %s, %v; want no figures", b, err)
	}

	// Sent before the period, though delivered in it.
	sendAt(t, s, base.Add(-2*time.Hour), "a", wire.SendRequest{ID: "old", To: "beta", Text: "x"})
	deliverAt(t, s, base, "old")
	for i, wait := range []time.Duration{3 * time.Second, 12 * time.Minute, 5 * time.Second} {
		id := fmt.Sprint("m", i)
		sendAt(t, s, base, "a", wire.SendRequest{ID: id, To: "beta", Text: "x"})
		deliverAt(t, s, base.Add(wait), id)
	}
	// Neither a person's post nor a message that failed is counted.
	at(t, base)
	posts, err := s.post(ctx, first.Thread, wire.PersonPost{ID: "p", To: "beta", Text: "x"})
	if err != nil {
		t.Fatal(err)
	}
	deliverAt(t, s, base.Add(40*time.Minute), posts[0].ID)
	sendAt(t, s, base, "a", wire.SendRequest{ID: "failed", To: "beta", Text: "x"})
	at(t, base.Add(45*time.Minute))
	if err := s.setState(ctx, "failed", wire.StateFailed, "because"); err != nil {
		t.Fatal(err)
	}

	st = stats(t, s, base.Add(time.Hour), time.Hour)
	want := wire.DeliveryStats{WaitMedianSeconds: 5, WaitP90Seconds: 720, WaitLongestSeconds: 720}
	if st.Delivery == nil || *st.Delivery != want {
		t.Errorf("delivery = %+v, want %+v", st.Delivery, want)
	}
}

// A daemon reports a result again when the broker's answer to it was lost, and when Claude Code's
// receipt comes after the daemon took the message as delivered. Neither is a later delivery; one
// that follows a hold is.
func TestStatsCountsTheWaitToTheFirstDelivered(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	sendAt(t, s, base, "a", wire.SendRequest{ID: "m", To: "beta", Text: "x"})
	set := func(after time.Duration, st wire.State, reason string) {
		t.Helper()
		at(t, base.Add(after))
		if err := s.setState(context.Background(), "m", st, reason); err != nil {
			t.Fatal(err)
		}
	}
	longest := func() float64 {
		t.Helper()
		return stats(t, s, base.Add(time.Hour), 2*time.Hour).Delivery.WaitLongestSeconds
	}
	set(3*time.Second, wire.StateDelivered, "")
	set(5*time.Minute, wire.StateDelivered, "a late receipt")
	if got := longest(); got != 3 {
		t.Errorf("reported delivered twice: waited %vs, want 3", got)
	}
	set(6*time.Minute, wire.StateHeld, "")
	set(10*time.Minute, wire.StateDelivered, "")
	if got := longest(); got != 600 {
		t.Errorf("held, then delivered: waited %vs, want 600", got)
	}
}

// A message sent on to a successor has waited since it was first sent.
func TestStatsCountsASuccessorsWaitFromTheFirstSend(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host2", "b1", "bob")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	sendAt(t, s, base, "a", wire.SendRequest{ID: "m", To: "bob", Text: "x"})
	restart(t, s, "host2", "b1", "b2")
	at(t, base.Add(time.Minute))
	if err := s.setState(context.Background(), "m", wire.StateFailed, "the session has ended"); err != nil {
		t.Fatal(err)
	}
	deliverAt(t, s, base.Add(90*time.Second), "m")

	st := stats(t, s, base.Add(time.Hour), 2*time.Hour)
	if st.Messages.Delivered != 1 || st.Delivery.WaitMedianSeconds != 90 {
		t.Errorf("messages = %+v, delivery = %+v; want one delivered after 90s", st.Messages, st.Delivery)
	}
}

func TestSpread(t *testing.T) {
	for _, c := range []struct {
		secs                 []float64
		median, p90, longest float64
	}{
		{nil, 0, 0, 0},
		{[]float64{7}, 7, 7, 7},
		{[]float64{30, 10}, 20, 30, 30},
		{[]float64{5, 1, 3}, 3, 5, 5},
		{[]float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 5.5, 9, 10},
	} {
		var ds []time.Duration
		for _, s := range c.secs {
			ds = append(ds, time.Duration(s*float64(time.Second)))
		}
		if m, p, l := spread(ds); m != c.median || p != c.p90 || l != c.longest {
			t.Errorf("spread(%v) = %v, %v, %v; want %v, %v, %v", c.secs, m, p, l, c.median, c.p90, c.longest)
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

// A send that names no live session, or a title more than one has, is refused and stores no message; the report
// still counts it, by reason and by whether it named a title or a role.
func TestStatsCountsSendsThatReachedNoOne(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	r := func(id, title string, roles ...string) wire.Report {
		return wire.Report{ID: id, Title: title, Roles: roles, Harness: wire.HarnessClaude, Status: wire.StatusIdle}
	}
	if err := s.syncHost(ctx, "host1", []wire.Report{r("a", "alpha"), r("b", "beta", "ci-engineer")}); err != nil {
		t.Fatal(err)
	}
	if err := s.syncHost(ctx, "host2", []wire.Report{r("c", "beta", "ci-engineer")}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	refused := func(when time.Time, req wire.SendRequest, want wire.ErrorCode) {
		t.Helper()
		at(t, when)
		if _, err := s.send(ctx, "a", req); code(t, err) != want {
			t.Fatalf("send %+v: %v, want %s", req, err, want)
		}
	}

	refused(base, wire.SendRequest{ID: "1", To: "secret-missing", Text: "x"}, wire.ErrUnknownTo)
	refused(base.Add(time.Minute), wire.SendRequest{ID: "2", To: "beta", Text: "x"}, wire.ErrAmbiguous)
	// A role more than one live session has picks one of them, so it reaches someone.
	at(t, base.Add(2*time.Minute))
	send(t, s, "a", wire.SendRequest{ID: "3", Role: "ci-engineer", Text: "x"})
	refused(base.Add(3*time.Minute), wire.SendRequest{ID: "4", Role: "secret-role", Text: "x"}, wire.ErrUnknownTo)
	refused(base.Add(4*time.Minute), wire.SendRequest{ID: "5", Role: "secret-role", Group: "g", Text: "x"}, wire.ErrUnknownTo)
	// Refused for another reason: not counted.
	refused(base.Add(5*time.Minute), wire.SendRequest{ID: "6", To: "alpha", Text: "x"}, wire.ErrSelf)
	refused(base.Add(5*time.Minute), wire.SendRequest{ID: "7", Thread: "nope", Text: "x"}, wire.ErrUnknownThread)

	st := stats(t, s, base.Add(10*time.Minute), time.Hour)
	want := wire.UnreachedStats{UnknownTitle: 1, AmbiguousTitle: 1, UnknownRole: 2}
	if st.Unreached == nil || *st.Unreached != want {
		t.Fatalf("unreached = %+v, want %+v", st.Unreached, want)
	}
	if st.Messages.Sent != 1 || st.Asks.Asked != 1 {
		t.Errorf("a refused send counted as sent, or the send by role not: %+v", st)
	}
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"secret", "beta", "ci-engineer", "host1"} {
		if strings.Contains(string(b), leak) {
			t.Errorf("the report holds %q: %s", leak, b)
		}
	}

	// A broker with nothing refused still reports the counts, as zeros.
	if st := stats(t, open(t), base, time.Hour); st.Unreached == nil || *st.Unreached != (wire.UnreachedStats{}) {
		t.Errorf("nothing refused: unreached = %+v, want zeros", st.Unreached)
	}
}

// Refused sends are counted by the hour: a period counts the whole of each hour it overlaps.
func TestStatsUnreachedPeriodBoundary(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i, when := range []time.Time{base.Add(-61 * time.Minute), base.Add(-time.Minute), base.Add(30 * time.Minute)} {
		at(t, when)
		if _, err := s.send(ctx, "a", wire.SendRequest{ID: fmt.Sprint(i), To: "nobody", Text: "x"}); code(t, err) != wire.ErrUnknownTo {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		since time.Time
		want  int
	}{
		{base.Add(-2 * time.Hour), 3},
		{base.Add(-time.Hour), 2},   // 10:59 is in 10:00-11:00, before the period
		{base.Add(-time.Second), 2}, // 11:59:59 overlaps 11:00-12:00
		{base, 1},
		{base.Add(45 * time.Minute), 1},
		{base.Add(time.Hour), 0},
	} {
		at(t, base.Add(2*time.Hour))
		st, err := s.Stats(ctx, c.since)
		if err != nil {
			t.Fatal(err)
		}
		if st.Unreached.UnknownTitle != c.want {
			t.Errorf("since %s: %d unreached, want %d", c.since.Format(time.TimeOnly), st.Unreached.UnknownTitle, c.want)
		}
	}
}

// However many sends an agent makes to a missing title, the store keeps at most a row per hour for
// each reason and kind of name.
func TestStatsUnreachedStaysBounded(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i := range 200 {
		at(t, base.Add(time.Duration(i)*time.Minute))
		if _, err := s.send(ctx, "a", wire.SendRequest{ID: fmt.Sprint(i), To: "nobody", Text: "x"}); code(t, err) != wire.ErrUnknownTo {
			t.Fatal(err)
		}
	}
	var rows int
	if err := s.db.QueryRow(`SELECT count(*) FROM unreached`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 4 { // 200 minutes from 12:00 touch the hours 12 to 15
		t.Errorf("%d rows for 200 refused sends over four hours, want 4", rows)
	}
	if st := stats(t, s, base.Add(4*time.Hour), 24*time.Hour); st.Unreached.UnknownTitle != 200 {
		t.Errorf("unreached = %+v, want 200 by title", st.Unreached)
	}
}
