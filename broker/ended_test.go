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

// nothingInherits has w and c share a thread, then runs start, which ends w and leaves next live. It
// checks that neither a reply on the thread nor a message already waiting on it goes to next, which
// the refusal names, and that next can't send on the thread.
func nothingInherits(t *testing.T, s *Store, start func(), next, name string) {
	t.Helper()
	ctx := context.Background()
	ask := send(t, s, "w", wire.SendRequest{ID: "m1", To: "coordinator-dev01", Text: "PR open"})
	deliver(t, s, "m1")
	waiting := send(t, s, "c", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "revert it"})
	start()

	_, err := s.send(ctx, "c", wire.SendRequest{ID: "m3", Thread: ask.Thread, Text: "merge it"})
	we := refusal(t, err, wire.ErrEnded)
	if got := titles(we.Candidates); !slices.Equal(got, []string{name}) || we.Candidates[0].ID != next {
		t.Fatalf("candidates %+v, want %s", we.Candidates, next)
	}
	if !strings.Contains(we.Message, name) {
		t.Fatalf("the refusal doesn't name %s: %s", name, we.Message)
	}
	if _, err := s.message(ctx, "m3"); err == nil {
		t.Fatal("the refused reply was stored")
	}

	if err := s.setState(ctx, waiting.ID, wire.StateFailed, "the session has ended"); err != nil {
		t.Fatal(err)
	}
	if m, _ := s.message(ctx, waiting.ID); m.State != wire.StateFailed || m.To != "w" || m.Reason != "the session has ended" {
		t.Fatalf("the waiting message after its recipient ended: %+v", m)
	}
	if p, err := s.pending(ctx, "dev01"); err != nil || len(p) != 0 {
		t.Fatalf("pending: %+v, %v", p, err)
	}
	_, err = s.send(ctx, next, wire.SendRequest{ID: "m4", Thread: ask.Thread, Text: "x"})
	refusal(t, err, wire.ErrUnknownThread)
}

// Workers that run one at a time look just like a seat relaunched under a new title, so neither gets
// what was meant for the one before.
func TestTheNextWorkerInheritsNothing(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w", "agentbus-98", "agentbus", "engineer"))
	nothingInherits(t, s, func() {
		end(t, s, "dev01", "w")
		join(t, s, "dev01", seat("w2", "agentbus-104", "agentbus", "engineer"))
	}, "w2", "dev01/agentbus-104")

	// A send by role starts a thread with it as ever.
	if m := send(t, s, "c", wire.SendRequest{ID: "m5", Role: "engineer", Group: "agentbus", Text: "x"}); m.To != "w2" {
		t.Fatalf("a send by role went to %s, want w2", m.To)
	}
}

func TestAWorkerAlreadyRunningInheritsNothing(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	join(t, s, "dev01", seat("w", "spammy-943", "spammy-tickets", "engineer"))
	join(t, s, "dev01", seat("w2", "spammy-891", "spammy-tickets", "engineer"))
	nothingInherits(t, s, func() { end(t, s, "dev01", "w") }, "w2", "dev01/spammy-891")
}

// A restart or a Claude Code /clear gives a session a new ID under its title: a new session, which
// starts its own threads. It has no role here, so only its title makes it a candidate.
func TestARestartedSessionInheritsNothing(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "c", "coordinator-dev01")
	register(t, s, "dev01", "w", "infra")
	nothingInherits(t, s, func() { restart(t, s, "dev01", "w", "w2") }, "w2", "dev01/infra")

	if m := send(t, s, "w2", wire.SendRequest{ID: "m5", To: "coordinator-dev01", Text: "back"}); m.To != "c" {
		t.Fatalf("a restarted session's own thread went to %s", m.To)
	}
}

// The candidates are its own title on its own host, first, and its role in its group on any host.
func TestTheCandidatesAreTheTitleThenTheRole(t *testing.T) {
	s := open(t)
	register(t, s, "dev01", "a", "alice")
	join(t, s, "dev01", seat("s1", "pm", "agentbus", "product-manager"))
	ask := send(t, s, "a", wire.SendRequest{ID: "m1", To: "pm", Text: "x"})
	end(t, s, "dev01", "s1")
	join(t, s, "dev04", seat("o", "pm", "plansies"))
	join(t, s, "dev01", seat("g", "pm-plansies", "plansies", "product-manager"))
	join(t, s, "dev01", seat("s2", "pm", "agentbus"))
	join(t, s, "dev01", seat("s3", "a-pm", "agentbus", "product-manager"))
	join(t, s, "dev04", seat("s4", "pm-dev04", "agentbus", "product-manager"))

	_, err := s.send(context.Background(), "a", wire.SendRequest{ID: "m2", Thread: ask.Thread, Text: "x"})
	var got []string
	for _, c := range refusal(t, err, wire.ErrEnded).Candidates {
		got = append(got, c.ID)
	}
	if want := []string{"s2", "s3", "s4"}; !slices.Equal(got, want) {
		t.Fatalf("candidates %v, want %v", got, want)
	}
}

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

// A session with no roles shares none with another, so only its title could name a candidate.
func TestASessionWithNoRolesHasNoCandidateByRole(t *testing.T) {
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

// A worker isn't told to send to itself.
func TestTheSenderIsntACandidate(t *testing.T) {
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
