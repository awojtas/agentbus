package broker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// lostHost has bob on "lost", which stopped reporting an hour ago, bob on "new" and dave on
// "asleep", which stopped when lost did, with a message queued for each session that is down.
func lostHost(t *testing.T) (s *Store, start time.Time) {
	t.Helper()
	s = open(t)
	start = time.Now()
	at(t, start.Add(-time.Hour))
	register(t, s, "lost", "b-lost", "bob")
	register(t, s, "asleep", "d", "dave")
	at(t, start)
	register(t, s, "new", "b-new", "bob")
	register(t, s, "h1", "a", "alice")
	send(t, s, "a", wire.SendRequest{ID: "m-lost", To: "lost/bob", Text: "hi"})
	send(t, s, "a", wire.SendRequest{ID: "m-asleep", To: "dave", Text: "hi"})
	return s, start
}

func TestEndHostFreesItsTitlesAndFailsWhatWaited(t *testing.T) {
	s, start := lostHost(t)
	ctx := context.Background()
	we := refusal(t, sendErr(s, "x1", "bob"), wire.ErrAmbiguous)
	for _, c := range we.Candidates {
		if c.Unheard != (c.Host == "lost") {
			t.Errorf("candidate %s: unheard %v", c.Host, c.Unheard)
		}
		if c.Host == "lost" && !c.LastSeen.Equal(start.Add(-time.Hour)) {
			t.Errorf("lost was last heard from %s", c.LastSeen)
		}
	}

	sessions, failed, err := s.EndHost(ctx, "lost")
	if err != nil || sessions != 1 || failed != 1 {
		t.Fatalf("EndHost = %d, %d, %v; want 1 session and 1 message", sessions, failed, err)
	}
	if m := send(t, s, "a", wire.SendRequest{ID: "m2", To: "bob", Text: "hi"}); m.To != "b-new" {
		t.Errorf("a send by title went to %s", m.To)
	}
	m, err := s.message(ctx, "m-lost")
	if err != nil || m.State != wire.StateFailed || m.Reason != endedHostReason {
		t.Errorf("the lost session's message: %+v, %v", m, err)
	}

	// The machine that is only asleep keeps its session and its message.
	if got := listed(t, s)["d"]; got.Status != wire.StatusIdle || !got.Unheard {
		t.Errorf("dave = %+v", got)
	}
	register(t, s, "asleep", "d", "dave")
	if p, err := s.pending(ctx, "asleep"); err != nil || len(p) != 1 || p[0].ID != "m-asleep" {
		t.Errorf("pending on asleep: %+v, %v", p, err)
	}
}

func TestAnEndedHostThatComesBackListsItsSessionsAgain(t *testing.T) {
	s, _ := lostHost(t)
	if _, _, err := s.EndHost(context.Background(), "lost"); err != nil {
		t.Fatal(err)
	}
	if got := listed(t, s)["b-lost"].Status; got != wire.StatusGone {
		t.Fatalf("status %s, want gone", got)
	}
	register(t, s, "lost", "b-lost", "bob")
	if got := listed(t, s)["b-lost"]; got.Status != wire.StatusIdle || got.Unheard {
		t.Fatalf("back as %+v", got)
	}
	if m := send(t, s, "a", wire.SendRequest{ID: "m2", To: "lost/bob", Text: "hi"}); m.To != "b-lost" {
		t.Fatalf("a send went to %s", m.To)
	}
	// What was failed isn't delivered after its sender was told so.
	if p, err := s.pending(context.Background(), "lost"); err != nil || len(p) != 1 || p[0].ID != "m2" {
		t.Fatalf("pending: %+v, %v", p, err)
	}
}

func TestEndHostSettlesWhatWasHeld(t *testing.T) {
	s, _ := lostHost(t)
	ctx := context.Background()
	if err := s.setState(ctx, "m-lost", wire.StateHeld, "asking"); err != nil {
		t.Fatal(err)
	}
	if _, failed, err := s.EndHost(ctx, "lost"); err != nil || failed != 0 {
		t.Fatalf("EndHost: %d failed, %v", failed, err)
	}
	if m, _ := s.message(ctx, "m-lost"); m.State != wire.StateUnconfirmed || m.Reason != heldEndedReason {
		t.Fatalf("the held message: %+v", m)
	}
}

// A machine undone with setup --undo has no live session, but what was queued for it still waits.
func TestEndHostFailsWhatWaitsForAHostWithNoLiveSession(t *testing.T) {
	s, _ := lostHost(t)
	end(t, s, "lost", "b-lost")
	sessions, failed, err := s.EndHost(context.Background(), "lost")
	if err != nil || sessions != 0 || failed != 1 {
		t.Fatalf("EndHost = %d, %d, %v; want 0 sessions and 1 message", sessions, failed, err)
	}
}

func TestEndHostRefuses(t *testing.T) {
	s, start := lostHost(t)
	ctx := context.Background()
	// A machine still reporting, up to the moment it counts as not heard from.
	at(t, start.Add(unheardAfter))
	if _, _, err := s.EndHost(ctx, "new"); err == nil || !strings.Contains(err.Error(), "still reporting") {
		t.Errorf("a machine still reporting: %v", err)
	}
	if got := listed(t, s)["b-new"].Status; got != wire.StatusIdle {
		t.Errorf("its session is %s", got)
	}
	// A name that is wrong is answered with those that aren't reporting.
	at(t, start)
	_, _, err := s.EndHost(ctx, "lots")
	if err == nil || !strings.Contains(err.Error(), "lost") || !strings.Contains(err.Error(), "asleep") || strings.Contains(err.Error(), "new") {
		t.Errorf("an unknown machine: %v", err)
	}
	if _, _, err := s.EndHost(ctx, "lost"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.EndHost(ctx, "lost"); err == nil {
		t.Error("a machine with nothing left to end was taken")
	}
}

func sendErr(s *Store, id, to string) error {
	_, err := s.send(context.Background(), "a", wire.SendRequest{ID: id, To: to, Text: "hi"})
	return err
}
