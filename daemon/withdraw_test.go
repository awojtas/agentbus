package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

func (h *harness) withdraw(id string) (wire.Message, error) {
	return h.cl.Withdraw(context.Background(), wire.WithdrawRequest{ID: id, From: wire.Identity{idVar: "s1"}})
}

func (h *harness) wantWithdrawn(t *testing.T, id string) {
	t.Helper()
	if m, err := h.withdraw(id); err != nil || m.State != wire.StateWithdrawn {
		t.Fatalf("withdraw %s = %+v, %v, want withdrawn", id, m, err)
	}
}

// askWithdrawal asks to take back from's message id with nobody to settle it, and returns once the
// broker has the request.
func (h *harness) askWithdrawal(t *testing.T, from, id string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); h.bus.Withdraw(ctx, id, wire.Withdrawal{From: from}) }()
	defer func() { cancel(); <-done }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		msgs, err := h.bus.Inbox(context.Background(), wire.Lookup{Session: from})
		if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(msgs, func(m wire.Message) bool { return m.ID == id && m.Withdrawing }) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the broker never had the request to withdraw %s", id)
		}
	}
}

func tooLate(err error) bool {
	var we *wire.Error
	return errors.As(err, &we) && we.Code == wire.ErrTooLate
}

// A message is taken back whatever is ahead of it, and the ones around it still arrive in order.
func TestWithdrawTakesAMessageOffItsRecipientsQueue(t *testing.T) {
	h := start(t)
	h.claude.setStatus("busy")
	for _, id := range []string{"m1", "m2", "m3", "m4"} {
		h.queue(t, id, "recv")
	}
	h.wantWithdrawn(t, "m3")
	h.wantWithdrawn(t, "m1") // the one being delivered
	h.claude.setStatus("idle")
	h.gotOnly(t, "m2")
	h.gotOnly(t, "m4")
	h.waitState(t, "m4", wire.StateDelivered)
	for _, id := range []string{"m1", "m3"} {
		h.waitState(t, id, wire.StateWithdrawn)
	}
	if _, err := h.withdraw("m2"); !tooLate(err) {
		t.Errorf("withdrawing a delivered message = %v, want too_late", err)
	}
}

func TestWithdrawnMessageGivesNoNotice(t *testing.T) {
	shortPolls(t)
	shortFollow(t)
	h := startFronted(t, nil, quickSends(t))
	alice := h.alice(t)
	h.claude.setStatus("busy")
	if m := h.sendFrom(t, alice, "m1", "recv"); m.State != wire.StateQueued {
		t.Fatalf("state = %s, want queued", m.State)
	}
	m, err := h.cl.Withdraw(context.Background(), wire.WithdrawRequest{ID: "m1", From: wire.Identity{idVar: alice}})
	if err != nil || m.State != wire.StateWithdrawn {
		t.Fatalf("withdraw = %+v, %v, want withdrawn", m, err)
	}
	if d, ok := h.nextWithin(t, time.Second, alice); ok {
		t.Fatalf("a notice for a withdrawn message: %+v", d)
	}
}

// The recipient's daemon settles a request made while it was away before it delivers anything.
func TestWithdrawWhileTheDaemonIsAwayIsSettledOnItsReturn(t *testing.T) {
	h := start(t)
	h.stop()
	h.queue(t, "m1", "recv")
	h.queue(t, "m2", "recv")
	h.askWithdrawal(t, "s1", "m1")
	h.restart()
	h.gotOnly(t, "m2")
	h.waitState(t, "m1", wire.StateWithdrawn)
}

// A daemon killed between handing a message over and reporting it leaves the next one unable to say.
func TestWithdrawAfterADaemonDiedHandingItOverIsUnconfirmed(t *testing.T) {
	h := start(t)
	h.stop()
	h.queue(t, "m1", "recv")
	data, _ := json.Marshal(map[string]time.Time{"m1": time.Now()})
	if err := os.WriteFile(filepath.Join(h.dir, "handed.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	h.claude.setStatus("busy")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	h.bus.Withdraw(ctx, "m1", wire.Withdrawal{From: "s1"})
	h.restart()
	if m := h.waitState(t, "m1", wire.StateUnconfirmed); m.Reason != handedReason {
		t.Errorf("reason = %q", m.Reason)
	}
}

func TestHandedOverIsRecordedBeforeAndForgottenAfter(t *testing.T) {
	h := start(t)
	path := filepath.Join(h.dir, "handed.json")
	marked := func() bool {
		data, _ := os.ReadFile(path)
		var m map[string]json.RawMessage
		json.Unmarshal(data, &m)
		_, ok := m["m1"]
		return ok
	}
	longReceiptWait(t)
	sent := h.sendAsync(t, "m1", "recv", "hi")
	h.gotOnly(t, "m1")
	if !marked() {
		t.Error("the session had the message before it was recorded as handed over")
	}
	h.claude.receipt("delivered")
	<-sent
	for deadline := time.Now().Add(5 * time.Second); marked(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("still recorded as handed over once the broker had its result")
		}
	}
}

// settles checks a withdrawal's answer against whether the message arrived.
func settles(t *testing.T, id string, st wire.State, arrived bool) {
	t.Helper()
	if arrived != (st == wire.StateDelivered) || !arrived && st != wire.StateWithdrawn {
		t.Fatalf("%s ended %s, and arrived = %t", id, st, arrived)
	}
}

func TestWithdrawRacesAClaudeDelivery(t *testing.T) {
	h := start(t)
	outcomes := map[wire.State]int{}
	for i := range 9 { // under the broker's limit for two sessions in a minute
		id := "m" + strconv.Itoa(i)
		h.claude.setStatus("busy")
		h.queue(t, id, "recv")
		h.claude.setStatus("idle")
		// The delivery looks at the session once a second.
		time.Sleep(rand.N(time.Second))
		m, err := h.withdraw(id)
		if err != nil && !tooLate(err) {
			t.Fatal(err)
		}
		if err != nil {
			m = h.waitState(t, id, wire.StateDelivered)
		}
		arrived := false
		select {
		case lines := <-h.claude.got:
			arrived = lines[1]["msg_id"] == messageUUID(id)
		case <-time.After(200 * time.Millisecond):
		}
		settles(t, id, m.State, arrived)
		outcomes[m.State]++
	}
	t.Log(outcomes)
}

func TestWithdrawRacesAnOpenCodeDelivery(t *testing.T) {
	outcomes := map[wire.State]int{}
	for range 3000 {
		o := newOpenCode(func() {}, func(string) {}, func(string) {})
		ctx, stop := context.WithCancel(context.Background())
		asked := make(chan struct{})
		arrived := make(chan bool, 1)
		go func() {
			d, ok := o.next(ctx, wire.DeliveryPoll{PID: 1, Idle: []string{"ses"}})
			if ok {
				o.result(wire.DeliveryResult{ID: d.ID, State: wire.StateDelivered})
			}
			arrived <- ok
		}()
		go close(asked)
		st, _ := o.deliver(ctx, wire.Handle{OpenCodeSession: "ses"}, wire.Message{ID: "m1"}, asked, func() bool { return true })
		stop()
		settles(t, "m1", st, <-arrived)
		outcomes[st]++
	}
	t.Log(outcomes)
}

// A message the plugin hands back, its session no longer idle, can be withdrawn after all.
func TestWithdrawTakesBackAMessageOpenCodeHandsBack(t *testing.T) {
	shortPolls(t)
	openCodeResultWait = time.Minute
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	h.sendAsync(t, "m1", "oc", "hi")
	if _, ok := h.nextWithin(t, 5*time.Second, sid); !ok {
		t.Fatal("no delivery")
	}
	got := make(chan wire.Message, 1)
	go func() {
		m, err := h.withdraw("m1")
		if err != nil {
			t.Error(err)
		}
		got <- m
	}()
	select {
	case m := <-got:
		t.Fatalf("answered %s while the plugin had the message", m.State)
	case <-time.After(500 * time.Millisecond):
	}
	h.result(t, wire.DeliveryResult{ID: "m1", State: wire.StateQueued})
	if m := <-got; m.State != wire.StateWithdrawn {
		t.Fatalf("state = %s, want withdrawn", m.State)
	}
	if d, ok := h.next(t, sid); ok {
		t.Errorf("a withdrawn message was handed out: %+v", d)
	}
}

func shortSettle(t *testing.T) {
	old := codexSettle
	codexSettle = 200 * time.Millisecond
	t.Cleanup(func() { codexSettle = old })
}

// takeTurn starts a turn with it if it is still queued, and reports whether it was. As Codex does, it
// takes the item off the queue only once the turn has started, so a delete from another process can
// still find it there; and the rollout shows the turn, then its message, each after lag.
func (f *fakeCodex) takeTurn(it fakeItem, lag time.Duration) bool {
	if !slices.ContainsFunc(f.queue(), func(x fakeItem) bool { return x.ID == it.ID }) {
		return false
	}
	time.Sleep(lag)
	f.write(taskStarted)
	time.Sleep(lag)
	f.write(it.userMessage())
	defer lockQueue(f.dir)()
	data, _ := json.Marshal(slices.DeleteFunc(f.queue(), func(x fakeItem) bool { return x.ID == it.ID }))
	if err := os.WriteFile(filepath.Join(f.dir, "queue.json"), data, 0o600); err != nil {
		f.t.Fatal(err)
	}
	return true
}

func TestWithdrawRacesACodexTurn(t *testing.T) {
	shortSettle(t)
	f := newFakeCodex(t)
	cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
	outcomes := map[wire.State]int{}
	h := f.registration().Handle
	for i := range 20 {
		id := "m" + strconv.Itoa(i)
		asked, got := make(chan struct{}), make(chan wire.State, 1)
		go func() {
			st, _ := cx.deliver(context.Background(), h, wire.Message{ID: id, Text: "hi", Sent: time.Now()}, false, func() {}, asked,
				func() (wire.Handle, bool) { return h, true })
			got <- st
		}()
		it := f.waitQueued()
		// Starting an app-server takes about as long, so the turn starts on either side of the delete.
		go func() {
			time.Sleep(rand.N(20 * time.Millisecond))
			close(asked)
		}()
		time.Sleep(rand.N(100 * time.Millisecond))
		arrived := f.takeTurn(it, rand.N(100*time.Millisecond))
		st := <-got
		settles(t, id, st, arrived)
		outcomes[st]++
	}
	t.Log(outcomes)
}

func TestWithdrawTakesAMessageOffACodexThreadsQueue(t *testing.T) {
	shortSettle(t)
	f := newFakeCodex(t)
	h := f.startCodex(t)
	h.sendAsync(t, "m1", "cx", "hello")
	f.waitQueued()
	h.queue(t, "m2", "cx")
	h.wantWithdrawn(t, "m2") // behind m1, so not at Codex yet
	h.wantWithdrawn(t, "m1")
	if q := f.queue(); len(q) != 0 {
		t.Errorf("queue = %+v", q)
	}
}

// What an earlier daemon left with Codex is settled from Codex's queue and rollout.
func TestWithdrawSettlesWhatAnEarlierDaemonGaveCodex(t *testing.T) {
	shortSettle(t)
	it := fakeItem{ID: "q1", ClientID: messageUUID("m1"), Text: "earlier"}
	for name, c := range map[string]struct {
		queued, landed, handed bool
		want                   wire.State
	}{
		"still queued":              {queued: true, want: wire.StateWithdrawn},
		"queued and recorded":       {queued: true, handed: true, want: wire.StateWithdrawn},
		"taken by a turn":           {landed: true, handed: true, want: wire.StateDelivered},
		"never given to Codex":      {want: wire.StateWithdrawn},
		"in neither, though handed": {handed: true, want: wire.StateUnconfirmed},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeCodex(t)
			if c.landed {
				f.startTurn(it)
			}
			if c.queued {
				data, _ := json.Marshal([]fakeItem{it})
				if err := os.WriteFile(filepath.Join(f.dir, "queue.json"), data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
			st, reason, err := cx.recall(context.Background(), f.registration().Handle, "m1", c.handed, new(string))
			if err != nil || st != c.want {
				t.Errorf("recall = %s (%s), %v, want %s", st, reason, err, c.want)
			}
			if q := f.queue(); len(q) != 0 {
				t.Errorf("queue = %+v", q)
			}
		})
	}
}

// Hooks and a compaction run between a turn's start and its message, for longer than codexSettle, so a
// turn that hasn't shown its message yet may be starting with the one just deleted.
func TestWithdrawWaitsForACodexTurnToShowItsMessage(t *testing.T) {
	shortSettle(t)
	it := fakeItem{ID: "q1", ClientID: messageUUID("m1"), Text: "hi"}
	other := fakeItem{ID: "q2", ClientID: messageUUID("m2"), Text: "other"}
	for name, c := range map[string]struct {
		shows string
		want  wire.State
	}{
		"its own message":     {it.userMessage(), wire.StateDelivered},
		"another message":     {other.userMessage(), wire.StateWithdrawn},
		"none, as it aborted": {`{"type":"event_msg","payload":{"type":"turn_aborted"}}`, wire.StateWithdrawn},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeCodex(t)
			f.write(taskStarted)
			cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
			got := make(chan wire.State, 1)
			go func() {
				st, _, _ := cx.settle(context.Background(), &rolloutWatch{want: []byte(it.ClientID)}, f.registration().Handle.CodexRollout)
				got <- st
			}()
			select {
			case st := <-got:
				t.Fatalf("answered %s before the turn showed its message", st)
			case <-time.After(3 * codexSettle):
			}
			f.write(c.shows)
			if st := <-got; st != c.want {
				t.Errorf("settled as %s, want %s", st, c.want)
			}
		})
	}
	cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
	if st, _, _ := cx.settle(context.Background(), &rolloutWatch{}, ""); st != wire.StateUnconfirmed {
		t.Errorf("with no rollout to look in, settled as %s, want unconfirmed", st)
	}
}

// deliverToEnding queues m1 on the thread and ends its session, by what current answers from then on.
func (f *fakeCodex) deliverToEnding(ctx context.Context, h, then wire.Handle, live bool) (end func(), result <-chan wire.State) {
	cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
	ended := make(chan struct{})
	got := make(chan wire.State, 1)
	go func() {
		st, _ := cx.deliver(ctx, h, wire.Message{ID: "m1", Text: "hi", Sent: time.Now()}, false, func() {}, nil, func() (wire.Handle, bool) {
			select {
			case <-ended:
				return then, live
			default:
				return h, true
			}
		})
		got <- st
	}()
	f.waitQueued()
	return func() { close(ended) }, got
}

// Codex deletes an item only after starting its turn, so taking a message back from an ended session
// can find one that a turn already has.
func TestCodexTurnStartingAsItsSessionEndsIsDelivered(t *testing.T) {
	for name, live := range map[string]bool{"ended": false, "moved to another thread": true} {
		t.Run(name, func(t *testing.T) {
			shortSettle(t)
			f := newFakeCodex(t)
			end, got := f.deliverToEnding(t.Context(), f.registration().Handle, wire.Handle{CodexThread: "thread-2"}, live)
			it := f.waitQueued()
			f.write(taskStarted)
			end()
			f.waitFor("never took the message back", func() bool { return len(f.queue()) == 0 })
			select {
			case st := <-got:
				t.Fatalf("answered %s before the turn showed its message", st)
			case <-time.After(3 * codexSettle):
			}
			f.write(it.userMessage())
			f.wantState(got, wire.StateDelivered)
		})
	}
}

// Codex can die between a turn's start and its message, and then the rollout never says.
func TestCodexTurnThatNeverShowsItsMessageIsUnconfirmed(t *testing.T) {
	shortSettle(t)
	old := codexOpenWait
	codexOpenWait = 2 * codexSettle
	t.Cleanup(func() { codexOpenWait = old })
	f := newFakeCodex(t)
	end, got := f.deliverToEnding(t.Context(), f.registration().Handle, wire.Handle{}, false)
	f.write(taskStarted)
	end()
	f.wantState(got, wire.StateUnconfirmed)
}

// The message is off Codex's queue by then, so the next daemon couldn't find what became of it.
func TestStoppingWhileAnEndedCodexSessionSettlesIsUnconfirmed(t *testing.T) {
	f := newFakeCodex(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	end, got := f.deliverToEnding(ctx, f.registration().Handle, wire.Handle{}, false)
	end()
	f.waitFor("never took the message back", func() bool { return len(f.queue()) == 0 })
	stop()
	f.wantState(got, wire.StateUnconfirmed)
}
