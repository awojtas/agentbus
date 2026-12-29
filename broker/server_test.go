package broker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

func newServer(t *testing.T) (*Server, *client.Broker) {
	t.Helper()
	return newServerOver(t, func(h http.Handler) (*http.Client, string) {
		hs := httptest.NewServer(h)
		t.Cleanup(hs.Close)
		return hs.Client(), hs.URL
	})
}

// direct is a transport that calls a handler without a network: a goroutine waiting on a socket
// keeps a synctest bubble's clock from moving.
type direct struct{ h http.Handler }

func (d direct) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	d.h.ServeHTTP(rec, r)
	return rec.Result(), nil
}

func newServerOver(t *testing.T, serve func(http.Handler) (*http.Client, string)) (*Server, *client.Broker) {
	t.Helper()
	s := NewServer(open(t))
	s.sendWait, s.pollWait = 200*time.Millisecond, 300*time.Millisecond
	hc, url := serve(s.Handler())
	b := client.NewBroker(hc, url, "")
	ctx := context.Background()
	if err := b.Sync(ctx, "h1", []wire.Report{{ID: "a", Title: "alice", Harness: wire.HarnessClaude, Status: wire.StatusIdle}}); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx, "h2", []wire.Report{{ID: "b", Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusBusy}}); err != nil {
		t.Fatal(err)
	}
	return s, b
}

func TestSendAnswersQueuedWhenNobodyDelivers(t *testing.T) {
	_, b := newServer(t)
	m, err := b.Send(context.Background(), wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateQueued || m.ToHost != "h2" {
		t.Fatalf("got %+v, want queued for h2", m)
	}
}

func TestSendAnswersTheDeliveryResult(t *testing.T) {
	s, b := newServer(t)
	s.sendWait = 5 * time.Second
	ctx := context.Background()
	go func() {
		msgs, _, err := b.Pending(ctx, "h2", "")
		for err == nil && len(msgs) == 0 {
			time.Sleep(10 * time.Millisecond)
			msgs, _, err = b.Pending(ctx, "h2", "")
		}
		if err == nil {
			err = b.SetState(ctx, msgs[0].ID, wire.StateUpdate{State: wire.StateDelivered})
		}
		if err != nil {
			t.Error(err)
		}
	}()
	m, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateDelivered {
		t.Fatalf("state = %s, want delivered", m.State)
	}
}

func TestSendByRoleAnswersHowManyItPickedFrom(t *testing.T) {
	for name, deliver := range map[string]bool{"once delivered": true, "when the wait times out": false} {
		t.Run(name, func(t *testing.T) {
			s, b := newServer(t)
			ctx := context.Background()
			ci := func(id string) wire.Report {
				return wire.Report{ID: id, Title: "ci-" + id, Group: "g", Roles: []string{"ci-engineer"},
					Harness: wire.HarnessClaude, Status: wire.StatusIdle}
			}
			if err := b.Sync(ctx, "h3", []wire.Report{ci("c1"), ci("c2")}); err != nil {
				t.Fatal(err)
			}
			if deliver {
				s.sendWait = 5 * time.Second
				go func() {
					msgs, _, err := b.Pending(ctx, "h3", "")
					for err == nil && len(msgs) == 0 {
						time.Sleep(10 * time.Millisecond)
						msgs, _, err = b.Pending(ctx, "h3", "")
					}
					if err == nil {
						err = b.SetState(ctx, msgs[0].ID, wire.StateUpdate{State: wire.StateDelivered})
					}
					if err != nil {
						t.Error(err)
					}
				}()
			}
			m, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", Role: "ci-engineer", Group: "g", Text: "hi"})
			if err != nil {
				t.Fatal(err)
			}
			want := wire.StateQueued
			if deliver {
				want = wire.StateDelivered
			}
			if m.State != want || m.Picked != 2 {
				t.Fatalf("answered %s, picked from %d; want %s, picked from 2", m.State, m.Picked, want)
			}
		})
	}
}

// In a synctest bubble, whose clock stands still while the broker works, so a slow disk can't use up
// the hold before the send is stored. SQLite's retries do sleep on that clock, so the hold is far
// longer than they are.
func TestPendingHoldsUntilAChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := newServerOver(t, func(h http.Handler) (*http.Client, string) {
			return &http.Client{Transport: direct{h}}, "http://broker"
		})
		s.pollWait = time.Minute
		ctx := context.Background()
		msgs, ver, err := b.Pending(ctx, "h2", "")
		if err != nil || len(msgs) != 0 || ver == "" {
			t.Fatalf("first poll = %v, %q, %v; want none, a version, no error", msgs, ver, err)
		}

		start := time.Now()
		if _, _, err := b.Pending(ctx, "h2", ver); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d < s.pollWait {
			t.Errorf("a poll with nothing new answered after %v, want it held for %v", d, s.pollWait)
		}

		type answer struct {
			msgs []wire.Message
			held time.Duration
		}
		got := make(chan answer, 1)
		go func() {
			start := time.Now()
			msgs, _, err := b.Pending(ctx, "h2", ver)
			if err != nil {
				t.Error(err)
			}
			got <- answer{msgs, time.Since(start)}
		}()
		synctest.Wait() // until the poll is held
		select {
		case a := <-got:
			t.Fatalf("a poll with nothing new answered %v at once, want it held", a.msgs)
		default:
		}
		if _, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"}); err != nil {
			t.Fatal(err)
		}
		a := <-got
		if len(a.msgs) != 1 || a.msgs[0].ID != "m1" {
			t.Fatalf("held poll answered %v, want m1", a.msgs)
		}
		if a.held >= s.pollWait {
			t.Errorf("held poll answered only when its hold of %v ended, want the send to wake it", s.pollWait)
		}

		start = time.Now()
		if _, _, err := b.Pending(ctx, "h2", "1"); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d >= s.pollWait {
			t.Errorf("a poll with a since from before a restart was held for %v, want it answered at once", d)
		}
	})
}

func TestSyncMarksUnreportedSessionsGone(t *testing.T) {
	_, b := newServer(t)
	ctx := context.Background()
	if err := b.Sync(ctx, "h2", nil); err != nil {
		t.Fatal(err)
	}
	_, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrUnknownTo {
		t.Fatalf("send to an ended session = %v, want unknown_recipient", err)
	}
	sessions, err := b.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if s.ID == "b" && s.Status != wire.StatusGone {
			t.Errorf("bob is %s, want gone", s.Status)
		}
	}
}

func TestRefusesAnotherProtocolVersion(t *testing.T) {
	s, _ := newServer(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/v1/sessions", nil)
	req.Header.Set(wire.ProtocolHeader, "1.0")
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != 400 {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

// pingPong has a and b reply to each other on one thread until the broker refuses one, and returns
// how many messages went through and the refusal.
func pingPong(t *testing.T, b *client.Broker) (int, *wire.Error) {
	t.Helper()
	ctx := context.Background()
	m, err := b.Send(ctx, wire.Post{ID: "m0", From: "a", To: "bob", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	from := []string{"b", "a"}
	for i := 1; i < 1000; i++ {
		_, err := b.Send(ctx, wire.Post{ID: fmt.Sprintf("m%d", i), From: from[i%2], Thread: m.Thread, Text: "and another thing"})
		var we *wire.Error
		if errors.As(err, &we) {
			return i, we
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("nothing stopped two sessions replying to each other")
	return 0, nil
}

func TestTwoSessionsReplyingAreStoppedByTheirPairRate(t *testing.T) {
	s, b := newServer(t)
	s.sendWait = time.Millisecond
	n, we := pingPong(t, b)
	if we.Code != wire.ErrPairRate || n != defaultLimits.PairPerMinute {
		t.Fatalf("stopped after %d by %s (%s), want after %d by %s", n, we.Code, we.Message, defaultLimits.PairPerMinute, wire.ErrPairRate)
	}
}

func TestTwoSessionsReplyingAreStoppedByTheThreadCap(t *testing.T) {
	s, b := newServer(t)
	s.sendWait = time.Millisecond
	s.store.SetLimits(Limits{PairPerMinute: 1000, SenderPerMinute: 1000})
	n, we := pingPong(t, b)
	if we.Code != wire.ErrThreadTurns || n != defaultLimits.ThreadTurns {
		t.Fatalf("stopped after %d by %s (%s), want after %d by %s", n, we.Code, we.Message, defaultLimits.ThreadTurns, wire.ErrThreadTurns)
	}
}
