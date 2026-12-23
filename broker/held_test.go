package broker

import (
	"context"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

// heldFor has alice, on h1, send bob, on h2, message m1, which bob's daemon reports held.
func heldFor(t *testing.T) (*Server, *client.Broker, wire.Message) {
	t.Helper()
	s, b := newServer(t)
	ctx := context.Background()
	m, err := b.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetState(ctx, m.ID, wire.StateUpdate{State: wire.StateHeld, Reason: "asking"}); err != nil {
		t.Fatal(err)
	}
	return s, b, m
}

func wantState(t *testing.T, s *Server, id string, st wire.State, reason string) {
	t.Helper()
	m, err := s.store.message(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if m.State != st || m.Reason != reason {
		t.Errorf("%s is %s (%q), want %s (%q)", id, m.State, m.Reason, st, reason)
	}
}

func TestAHeldMessageIsSettledOnceItsRecipientEnds(t *testing.T) {
	s, b, m := heldFor(t)
	ctx := context.Background()

	// Neither its live recipient's report nor another host's settles it.
	bob := wire.Report{ID: "b", Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusIdle}
	if err := b.Sync(ctx, "h2", []wire.Report{bob}); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx, "h1", nil); err != nil {
		t.Fatal(err)
	}
	wantState(t, s, m.ID, wire.StateHeld, "asking")

	// The end wakes whoever waits on the thread, and settles the message.
	s.pollWait = 10 * time.Second
	_, ver, err := b.Thread(ctx, m.Thread, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan wire.State, 1)
	go func() {
		view, _, err := b.Thread(ctx, m.Thread, 0, ver)
		if err != nil || len(view.Messages) != 1 {
			t.Errorf("thread = %+v, %v", view, err)
			got <- ""
			return
		}
		got <- view.Messages[0].State
	}()
	if err := b.Sync(ctx, "h2", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case st := <-got:
		if st != wire.StateUnconfirmed {
			t.Errorf("the thread's watcher saw %q, want unconfirmed", st)
		}
	case <-time.After(5 * time.Second):
		t.Error("the thread's watcher wasn't woken")
	}
	wantState(t, s, m.ID, wire.StateUnconfirmed, heldEndedReason)

	// A receipt that arrives after all says what happened.
	if err := b.SetState(ctx, m.ID, wire.StateUpdate{State: wire.StateDelivered}); err != nil {
		t.Fatal(err)
	}
	wantState(t, s, m.ID, wire.StateDelivered, "")
}

// A daemon retries a report the broker didn't take, so held can arrive after the end does.
func TestAMessageReportedHeldAfterItsRecipientEndedIsSettled(t *testing.T) {
	s, b, m := heldFor(t)
	ctx := context.Background()
	if err := b.Sync(ctx, "h2", nil); err != nil {
		t.Fatal(err)
	}
	if err := b.SetState(ctx, m.ID, wire.StateUpdate{State: wire.StateHeld, Reason: "asking"}); err != nil {
		t.Fatal(err)
	}
	wantState(t, s, m.ID, wire.StateUnconfirmed, heldEndedReason)
}

func TestASettledHeldMessageDoesNotKeepItsThread(t *testing.T) {
	s, b, m := heldFor(t)
	old := time.Now().Add(DefaultRetention + day)
	prune(t, s.store, old)
	if !hasThread(t, s.store, m.Thread) {
		t.Fatal("a thread with a message held for a live session was removed")
	}
	if err := b.Sync(context.Background(), "h2", nil); err != nil {
		t.Fatal(err)
	}
	prune(t, s.store, old)
	if hasThread(t, s.store, m.Thread) {
		t.Error("the settled message still keeps its thread")
	}
}
