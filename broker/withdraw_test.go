package broker

import (
	"context"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

// sendQueued sends m1 from a to b, which nothing delivers.
func sendQueued(t *testing.T, b *client.Broker) wire.Message {
	t.Helper()
	m, err := b.Send(context.Background(), wire.Post{ID: "m1", From: "a", To: "bob", Text: "hi"})
	if err != nil || m.State != wire.StateQueued {
		t.Fatalf("send = %+v, %v", m, err)
	}
	return m
}

func TestWithdrawWaitsForTheRecipientsDaemon(t *testing.T) {
	s, b := newServer(t)
	m := sendQueued(t, b)
	// The poll outlasts the withdrawal, however slowly that is stored.
	s.sendWait, s.pollWait = 5*time.Second, time.Minute
	ctx := context.Background()
	_, since, err := b.Pending(ctx, "h2", "")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		msgs, _, err := b.Pending(ctx, "h2", since)
		if err != nil || len(msgs) != 1 || !msgs[0].Withdrawing {
			t.Errorf("pending = %+v, %v, want the message marked withdrawing", msgs, err)
		}
		if err := b.SetState(ctx, "m1", wire.StateUpdate{State: wire.StateWithdrawn}); err != nil {
			t.Error(err)
		}
	}()
	for range 2 { // asking again gives the same answer
		got, err := b.Withdraw(ctx, "m1", wire.Withdrawal{From: "a"})
		if err != nil || got.State != wire.StateWithdrawn || got.Withdrawing {
			t.Fatalf("withdraw = %+v, %v, want withdrawn", got, err)
		}
	}
	view, _, err := b.Thread(ctx, m.Thread, 0, "")
	if err != nil || view.Messages[0].State != wire.StateWithdrawn {
		t.Errorf("thread = %+v, %v", view, err)
	}
	st, err := b.Stats(ctx, 0)
	if want := (wire.MessageStats{Sent: 1, Withdrawn: 1}); err != nil || st.Messages != want {
		t.Errorf("stats = %+v, %v, want %+v", st.Messages, err, want)
	}
}

// The request is kept, so a workstation that is away takes the message back when it returns.
func TestWithdrawFromAWorkstationThatIsAwayStands(t *testing.T) {
	s, b := newServer(t)
	sendQueued(t, b)
	s.sendWait = time.Minute
	at(t, time.Now().Add(2*unheardAfter))
	began := time.Now()
	m, err := b.Withdraw(context.Background(), "m1", wire.Withdrawal{From: "a"})
	if err != nil || m.State != wire.StateQueued || !m.Withdrawing {
		t.Fatalf("withdraw = %+v, %v, want queued and withdrawing", m, err)
	}
	if d := time.Since(began); d > 10*time.Second {
		t.Errorf("answered after %s, want at once", d)
	}
	msgs, _, err := b.Pending(context.Background(), "h2", "")
	if err != nil || len(msgs) != 1 || !msgs[0].Withdrawing {
		t.Errorf("pending = %+v, %v", msgs, err)
	}
}

func TestWithdrawAnswersUnsettledWhenNobodyDoes(t *testing.T) {
	_, b := newServer(t)
	sendQueued(t, b)
	m, err := b.Withdraw(context.Background(), "m1", wire.Withdrawal{From: "a"})
	if err != nil || m.State != wire.StateQueued || !m.Withdrawing {
		t.Fatalf("withdraw = %+v, %v, want queued and withdrawing", m, err)
	}
}

func TestWithdrawIsTheSendersOnly(t *testing.T) {
	_, b := newServer(t)
	m := sendQueued(t, b)
	ctx := context.Background()
	for _, c := range []struct {
		id, from string
		want     wire.ErrorCode
	}{{"m1", "b", wire.ErrNotFound}, {"nope", "a", wire.ErrNotFound}, {"m1", "", wire.ErrBadRequest}} {
		if _, err := b.Withdraw(ctx, c.id, wire.Withdrawal{From: c.from}); code(t, err) != c.want {
			t.Errorf("%s withdrawing %s = %v, want %s", c.from, c.id, err, c.want)
		}
	}
	if _, err := b.Post(ctx, m.Thread, wire.PersonPost{ID: "p1", To: "bob", Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Withdraw(ctx, "p1", wire.Withdrawal{From: "a"}); code(t, err) != wire.ErrNotFound {
		t.Errorf("withdrawing a person's post = %v", err)
	}
	msgs, _, err := b.Pending(ctx, "h2", "")
	if err != nil || len(msgs) != 2 || msgs[0].Withdrawing || msgs[1].Withdrawing {
		t.Errorf("pending = %+v, %v, want neither marked", msgs, err)
	}
}

func TestWithdrawIsTooLateOnceTheMessageLeftTheQueue(t *testing.T) {
	for _, st := range []wire.State{wire.StateDelivered, wire.StateHeld, wire.StateFailed, wire.StateUnconfirmed} {
		_, b := newServer(t)
		sendQueued(t, b)
		ctx := context.Background()
		if err := b.SetState(ctx, "m1", wire.StateUpdate{State: st, Reason: "why"}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Withdraw(ctx, "m1", wire.Withdrawal{From: "a"}); code(t, err) != wire.ErrTooLate {
			t.Errorf("withdrawing a %s message = %v, want too_late", st, err)
		}
		// Nor does a daemon's late word that it was withdrawn change what became of it.
		if err := b.SetState(ctx, "m1", wire.StateUpdate{State: wire.StateWithdrawn}); err != nil {
			t.Fatal(err)
		}
		msgs, err := b.Inbox(ctx, wire.Lookup{Session: "a"})
		if err != nil || msgs[0].State != st || msgs[0].Withdrawing {
			t.Errorf("inbox = %+v, %v, want %s", msgs, err, st)
		}
	}
}
