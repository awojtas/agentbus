package broker

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/wire"
)

// end marks the session id on host gone, as its daemon's next report does.
func end(t *testing.T, s *Store, host, id string) {
	t.Helper()
	var reports []wire.Report
	for _, sess := range listed(t, s) {
		if sess.Host == host && sess.ID != id && sess.Status != wire.StatusGone {
			reports = append(reports, wire.Report{ID: sess.ID, Title: sess.Title, Group: sess.Group, Roles: sess.Roles,
				Harness: sess.Harness, Status: sess.Status})
		}
	}
	if err := s.syncHost(context.Background(), host, reports); err != nil {
		t.Fatal(err)
	}
}

func seat(id, title, group string, roles ...string) wire.Report {
	return wire.Report{ID: id, Title: title, Group: group, Roles: roles}
}

// refusal is err's *wire.Error, failing unless it has code.
func refusal(t *testing.T, err error, code wire.ErrorCode) *wire.Error {
	t.Helper()
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != code {
		t.Fatalf("got %v, want %s", err, code)
	}
	return we
}

func titles(ss []wire.Session) []string {
	var out []string
	for _, s := range ss {
		out = append(out, s.Host+"/"+s.Title)
	}
	slices.Sort(out)
	return out
}

// A seat relaunched under a new title is the same seat: a reply to the one that ended reaches it.
func TestAReplyReachesTheSeatRelaunchedUnderANewTitle(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "dev01", "a", "infra")
	join(t, s, "dev01", seat("s1", "agentbus-seat-product-manager", "agentbus", "product-manager"))
	join(t, s, "dev01", seat("w", "agentbus-104", "agentbus", "engineer"))
	ask := send(t, s, "s1", wire.SendRequest{ID: "m1", To: "infra", Text: "which VM?"})
	deliver(t, s, "m1")
	end(t, s, "dev01", "s1")
	join(t, s, "dev01", seat("s2", "agentbus-product-manager", "agentbus", "product-manager"))

	r := send(t, s, "a", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "DEVWIN01"})
	if r.To != "s2" {
		t.Fatalf("the reply went to %s, want the relaunched seat s2", r.To)
	}
	p, err := s.pending(ctx, "dev01")
	if err != nil || len(p) != 1 {
		t.Fatalf("pending: %v, %v", p, err)
	}
	if want := "earlier session titled dev01/agentbus-seat-product-manager"; !strings.Contains(p[0].Text, want) {
		t.Fatalf("the relaunched seat's first message lacks %q:\n%s", want, p[0].Text)
	}
	// It may answer on the thread as the seat it took over.
	if back := send(t, s, "s2", wire.SendRequest{ID: "m3", Thread: ask.Thread, Text: "thanks"}); back.To != "a" {
		t.Fatalf("the relaunched seat's answer went to %s", back.To)
	}
}

// A seat's successor must be on the same host and in the same group; the title still wins first.
func TestASuccessorBySeatIsOnTheHostAndInTheGroup(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "a", "alice")
	join(t, s, "dev01", seat("s1", "pm", "agentbus", "product-manager"))
	ask := send(t, s, "a", wire.SendRequest{ID: "m1", To: "pm", Text: "x"})
	end(t, s, "dev01", "s1")
	join(t, s, "dev04", seat("o", "pm-dev04", "agentbus", "product-manager"))
	join(t, s, "dev01", seat("g", "pm-plansies", "plansies", "product-manager"))

	_, err := s.send(context.Background(), "a", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	refusal(t, err, wire.ErrEnded)

	join(t, s, "dev01", seat("s2", "pm", "agentbus"))
	join(t, s, "dev01", seat("s3", "pm-2", "agentbus", "product-manager"))
	if r := send(t, s, "a", wire.SendRequest{ID: "m3", Thread: ask.Thread, Text: "x"}); r.To != "s2" {
		t.Fatalf("the reply went to %s, want s2, which has the title", r.To)
	}
}

// Two live sessions with the role is no successor: the reply is refused, naming both.
func TestAReplyToAnEndedWorkerIsRefusedNamingTheSessionsWithItsRole(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w", "agentbus-98", "agentbus", "engineer"))
	ask := send(t, s, "w", wire.SendRequest{ID: "m1", To: "coordinator-dev01", Text: "PR open"})
	deliver(t, s, "m1")
	end(t, s, "dev01", "w")
	join(t, s, "dev01", seat("e1", "agentbus-104", "agentbus", "engineer"))
	join(t, s, "dev01", seat("e2", "agentbus-105", "agentbus", "engineer"))
	join(t, s, "dev01", seat("e3", "spammy-1", "spammy", "engineer"))

	_, err := s.send(context.Background(), "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "thanks"})
	we := refusal(t, err, wire.ErrEnded)
	if got, want := titles(we.Candidates), []string{"dev01/agentbus-104", "dev01/agentbus-105"}; !slices.Equal(got, want) {
		t.Fatalf("candidates %v, want %v", got, want)
	}
	for _, want := range []string{"dev01/agentbus-98", "has ended", "dev01/agentbus-104", "dev01/agentbus-105", "engineer"} {
		if !strings.Contains(we.Message, want) {
			t.Fatalf("the refusal lacks %q: %s", want, we.Message)
		}
	}
	if _, err := s.message(context.Background(), "m2"); err == nil {
		t.Fatal("the refused reply was stored")
	}
}

func TestAReplyToAnEndedSessionNoOneHoldsTheRoleOfIsRefused(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w", "agentbus-98", "agentbus", "engineer"))
	ask := send(t, s, "c", wire.SendRequest{ID: "m1", To: "agentbus-98", Text: "x"})
	end(t, s, "dev01", "w")

	_, err := s.send(context.Background(), "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	we := refusal(t, err, wire.ErrEnded)
	if len(we.Candidates) != 0 || !strings.Contains(we.Message, "no live session") {
		t.Fatalf("refusal: %s, candidates %v", we.Message, we.Candidates)
	}
}

// A session with no roles has no seat to take over: only its title finds a successor.
func TestASessionWithNoRolesHasNoSuccessorByRole(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w", "worker", "agentbus"))
	join(t, s, "dev01", seat("o", "other", "agentbus"))
	ask := send(t, s, "c", wire.SendRequest{ID: "m1", To: "worker", Text: "x"})
	end(t, s, "dev01", "w")

	_, err := s.send(context.Background(), "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	if we := refusal(t, err, wire.ErrEnded); len(we.Candidates) != 0 {
		t.Fatalf("candidates for a session with no roles: %v", we.Candidates)
	}
}

// The sender isn't its own party's successor, so a worker can still reply to a worker that ended.
func TestTheSenderIsntTheSuccessor(t *testing.T) {
	s := open(t)
	join(t, s, "dev01", seat("e1", "eng-1", "agentbus", "engineer"))
	join(t, s, "dev01", seat("e2", "eng-2", "agentbus", "engineer"))
	ask := send(t, s, "e1", wire.SendRequest{ID: "m1", To: "eng-2", Text: "x"})
	end(t, s, "dev01", "e1")

	_, err := s.send(context.Background(), "e2", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	if we := refusal(t, err, wire.ErrEnded); len(we.Candidates) != 0 {
		t.Fatalf("the sender was offered as a candidate: %v", we.Candidates)
	}
}

// A message queued for a session that ends before its delivery is sent on to its successor when its
// daemon reports it failed; with none, it stays failed.
func TestAQueuedMessageFollowsItsRecipientsSuccessor(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "dev01", "a", "infra")
	join(t, s, "dev01", seat("s1", "agentbus-seat-product-manager", "agentbus", "product-manager"))
	join(t, s, "dev01", seat("w", "agentbus-98", "agentbus", "engineer"))
	ask := send(t, s, "s1", wire.SendRequest{ID: "m1", To: "infra", Text: "which VM?"})
	deliver(t, s, "m1")
	r := send(t, s, "a", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "DEVWIN01"})
	lost := send(t, s, "a", wire.SendRequest{ID: "m3", To: "agentbus-98", Text: "x"})

	end(t, s, "dev01", "s1")
	end(t, s, "dev01", "w")
	join(t, s, "dev01", seat("s2", "agentbus-product-manager", "agentbus", "product-manager"))
	for _, id := range []string{r.ID, lost.ID} {
		if err := s.setState(ctx, id, wire.StateFailed, "the session has ended"); err != nil {
			t.Fatal(err)
		}
	}

	m, _ := s.message(ctx, r.ID)
	if m.To != "s2" || m.ToTitle != "agentbus-product-manager" || m.State != wire.StateQueued || m.Reason != "" {
		t.Fatalf("the queued reply after its recipient ended: %+v", m)
	}
	p, err := s.pending(ctx, "dev01")
	if err != nil || len(p) != 1 || p[0].ID != r.ID || !strings.Contains(p[0].Text, "earlier session") {
		t.Fatalf("pending: %+v, %v", p, err)
	}
	if m, _ := s.message(ctx, lost.ID); m.State != wire.StateFailed || m.To != "w" {
		t.Fatalf("a message with no successor: %+v", m)
	}
}

// A session that was already running beside the one that ended is another worker, not the one that
// took its place, so neither a reply nor a message already waiting goes to it.
func TestASessionAlreadyRunningIsntTheSuccessor(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w1", "spammy-943", "spammy-tickets", "engineer"))
	join(t, s, "dev01", seat("w2", "spammy-891", "spammy-tickets", "engineer"))
	ask := send(t, s, "w1", wire.SendRequest{ID: "m1", To: "coordinator-dev01", Text: "PR open"})
	deliver(t, s, "m1")
	waiting := send(t, s, "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "revert it"})
	end(t, s, "dev01", "w1")

	if err := s.setState(ctx, waiting.ID, wire.StateFailed, "the session has ended"); err != nil {
		t.Fatal(err)
	}
	if m, _ := s.message(ctx, waiting.ID); m.State != wire.StateFailed || m.To != "w1" {
		t.Fatalf("the waiting message after its recipient ended: %+v", m)
	}
	_, err := s.send(ctx, "c", wire.SendRequest{ID: "m3", Thread: ask.Thread, Text: "merge it"})
	we := refusal(t, err, wire.ErrEnded)
	if got, want := titles(we.Candidates), []string{"dev01/spammy-891"}; !slices.Equal(got, want) {
		t.Fatalf("candidates %v, want %v", got, want)
	}
	if p, err := s.pending(ctx, "dev01"); err != nil || len(p) != 0 {
		t.Fatalf("pending: %+v, %v", p, err)
	}
	// Nor may it speak on the thread as the one that ended.
	_, err = s.send(ctx, "w2", wire.SendRequest{ID: "m4", Thread: ask.Thread, Text: "x"})
	refusal(t, err, wire.ErrUnknownThread)
}

// Workers that share a role run beside each other, so the next one to start takes no one's place,
// even once it is the only one left.
func TestAWorkerStartedLaterIsntTheSuccessorOfOneOfSeveral(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w1", "spammy-943", "spammy-tickets", "engineer"))
	join(t, s, "dev01", seat("w2", "spammy-891", "spammy-tickets", "engineer"))
	ask := send(t, s, "c", wire.SendRequest{ID: "m1", To: "spammy-943", Text: "x"})
	end(t, s, "dev01", "w1")
	end(t, s, "dev01", "w2")
	join(t, s, "dev01", seat("w3", "spammy-960", "spammy-tickets", "engineer"))

	_, err := s.send(context.Background(), "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	refusal(t, err, wire.ErrEnded)
}

// A session missing from one report and back in the next was first registered when it first was.
func TestASessionBackAfterAMissedReportIsntTheSuccessor(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w2", "spammy-891", "spammy-tickets", "engineer"))
	end(t, s, "dev01", "w2")
	join(t, s, "dev01", seat("w1", "spammy-943", "spammy-tickets", "engineer"))
	ask := send(t, s, "c", wire.SendRequest{ID: "m1", To: "spammy-943", Text: "x"})
	end(t, s, "dev01", "w1")
	join(t, s, "dev01", seat("w2", "spammy-891", "spammy-tickets", "engineer"))

	_, err := s.send(context.Background(), "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	refusal(t, err, wire.ErrEnded)
}

// A database from before first_seen can't say when its sessions started, so none takes a place by role.
func TestASessionFromBeforeFirstSeenIsntTheSuccessor(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w1", "spammy-943", "spammy-tickets", "engineer"))
	ask := send(t, s, "c", wire.SendRequest{ID: "m1", To: "spammy-943", Text: "x"})
	end(t, s, "dev01", "w1")
	join(t, s, "dev01", seat("w2", "spammy-891", "spammy-tickets", "engineer"))
	if _, err := s.db.Exec(`UPDATE sessions SET first_seen = 0`); err != nil {
		t.Fatal(err)
	}

	_, err := s.send(context.Background(), "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	refusal(t, err, wire.ErrEnded)
}
