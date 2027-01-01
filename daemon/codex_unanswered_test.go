package daemon

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// shortRetry has a delivery Codex's app-server didn't answer look for its message again soon.
func shortRetry(t *testing.T) {
	old := codexRetry
	codexRetry = 50 * time.Millisecond
	t.Cleanup(func() { codexRetry = old })
}

// stillQueued checks that the broker isn't told an outcome for id while the adapter looks again.
func (h *harness) stillQueued(t *testing.T, id string) {
	t.Helper()
	time.Sleep(500 * time.Millisecond)
	if st, reason := h.state(t, id); st != wire.StateQueued {
		t.Fatalf("state = %s (%s), want queued: Codex may have it", st, reason)
	}
}

func TestMessageCodexQueuedUnansweredIsDelivered(t *testing.T) {
	// Found on the queue again, or still not listed when its turn starts.
	for name, back := range map[string]bool{"app-server back": true, "app-server still down": false} {
		t.Run(name, func(t *testing.T) {
			shortRetry(t)
			f := newFakeCodex(t)
			f.flag("die", true)
			h := f.startCodex(t)
			h.queue(t, "m1", "cx")
			it := f.waitQueued()
			f.flag("down", !back)
			h.stillQueued(t, "m1")
			if back {
				f.waitFor("never looked for the message again", func() bool { return f.called("thread/queue/update") > 0 })
			}
			f.startTurn(it)
			h.waitState(t, "m1", wire.StateDelivered)
			if n := f.called("thread/queue/add"); n != 1 {
				t.Errorf("queued %d times, want once", n)
			}
		})
	}
}

// Codex can also stop before it has queued the message, which looks the same until its queue is read.
func TestMessageCodexNeverAnsweredForAndHasntQueuedIsUnconfirmed(t *testing.T) {
	shortRetry(t)
	shortSettle(t)
	f := newFakeCodex(t)
	f.flag("lose", true)
	h := f.startCodex(t)
	h.queue(t, "m1", "cx")
	m := h.waitState(t, "m1", wire.StateUnconfirmed)
	if !strings.Contains(m.Reason, "stopped before answering thread/queue/add") {
		t.Errorf("reason = %q, want what Codex did", m.Reason)
	}
	if n := f.called("thread/queue/add"); n != 1 {
		t.Errorf("queued %d times, want once", n)
	}
}

func TestMessageAnEarlierDaemonGaveCodexOutlastsAnUnreachableAppServer(t *testing.T) {
	shortRetry(t)
	f := newFakeCodex(t)
	h := f.startCodex(t)
	h.queue(t, "m1", "cx")
	it := f.waitQueued()
	h.stop()
	f.flag("down", true)
	h.restart()
	h.stillQueued(t, "m1")
	updated := f.called("thread/queue/update")
	f.flag("down", false)
	f.waitFor("never found the message again", func() bool { return f.called("thread/queue/update") > updated })
	f.startTurn(it)
	h.waitState(t, "m1", wire.StateDelivered)
	if n := f.called("thread/queue/add"); n != 1 {
		t.Errorf("queued %d times, want once", n)
	}
}

func TestMessageCodexQueuedUnansweredCanBeWithdrawn(t *testing.T) {
	shortSettle(t)
	f := newFakeCodex(t)
	f.flag("die", true)
	h := f.startCodex(t)
	h.sendAsync(t, "m1", "cx", "hello")
	f.waitQueued()
	// Asked to, it looks for the message at once rather than after codexRetry.
	h.wantWithdrawn(t, "m1")
	if q := f.queue(); len(q) != 0 {
		t.Errorf("queue = %+v", q)
	}
}

// The next app-server answers that the item isn't there, which is also its answer once a turn has it.
func TestWithdrawalCodexCarriedOutUnansweredIsSettled(t *testing.T) {
	shortRetry(t)
	shortSettle(t)
	f := newFakeCodex(t)
	f.flag("drop", true)
	h := f.startCodex(t)
	h.sendAsync(t, "m1", "cx", "hello")
	f.waitQueued()
	h.queue(t, "m2", "cx")
	h.wantWithdrawn(t, "m1")
	f.startTurn(f.waitQueued())
	h.waitState(t, "m2", wire.StateDelivered)
}

func TestWithdrawalCodexCarriedOutUnansweredAfterATurnTookTheMessageIsDelivered(t *testing.T) {
	shortRetry(t)
	shortSettle(t)
	f := newFakeCodex(t)
	f.flag("drop", true)
	h := f.startCodex(t)
	h.sendAsync(t, "m1", "cx", "hello")
	it := f.waitQueued()
	f.write(taskStarted)
	h.askWithdrawal(t, "s1", "m1")
	f.waitFor("never asked again", func() bool { return f.called("thread/queue/delete") > 1 })
	h.stillQueued(t, "m1")
	f.write(it.userMessage())
	h.waitState(t, "m1", wire.StateDelivered)
}

// The daemon that started the delivery has stopped, so the next one takes the message back.
func TestWithdrawalCodexCarriedOutUnansweredIsSettledByTheNextDaemon(t *testing.T) {
	it := fakeItem{ID: "q1", ClientID: messageUUID("m1"), Text: "earlier"}
	for name, c := range map[string]struct {
		handed, turn, moved bool
		want                wire.State
	}{
		"handed over":                       {handed: true, want: wire.StateWithdrawn},
		"not known to be handed over":       {want: wire.StateWithdrawn},
		"a turn had it":                     {turn: true, want: wire.StateDelivered},
		"the session moved to a new thread": {moved: true, want: wire.StateUnconfirmed},
	} {
		t.Run(name, func(t *testing.T) {
			shortSettle(t)
			f := newFakeCodex(t)
			f.setQueue(it)
			f.flag("drop", true)
			cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
			h := f.registration().Handle
			var unanswered string
			if st, _, err := cx.recall(t.Context(), h, "m1", c.handed, &unanswered); err == nil {
				t.Fatalf("recall = %s, want an error while Codex hasn't answered", st)
			}
			if c.turn {
				f.write(taskStarted, it.userMessage())
			}
			if c.moved {
				h.CodexThread = "thread-2"
			}
			st, reason, err := cx.recall(t.Context(), h, "m1", c.handed, &unanswered)
			if err != nil || st != c.want {
				t.Errorf("recall = %s (%s), %v, want %s", st, reason, err, c.want)
			}
		})
	}
}

// A message that can't be taken back off an ended session's queue may still arrive once it is resumed.
func TestMessageLeftOnAnEndedCodexSessionsQueueIsUnconfirmed(t *testing.T) {
	for name, answered := range map[string]bool{"queued": true, "queued unanswered": false} {
		t.Run(name, func(t *testing.T) {
			shortSettle(t)
			f := newFakeCodex(t)
			f.flag("die", !answered)
			end, got := f.deliverToEnding(t.Context(), f.registration().Handle, wire.Handle{}, false)
			f.flag("down", true)
			end()
			f.wantState(got, wire.StateUnconfirmed)
		})
	}
}

func TestMessageCodexNeverHadFails(t *testing.T) {
	for flag, want := range map[string]string{
		"refuse": "Codex refused thread/queue/add: thread not found",
		"down":   "Codex's app-server stopped before answering initialize: no state database",
	} {
		t.Run(flag, func(t *testing.T) {
			f := newFakeCodex(t)
			f.flag(flag, true)
			h := f.startCodex(t)
			h.queue(t, "m1", "cx")
			if m := h.waitState(t, "m1", wire.StateFailed); m.Reason != want {
				t.Errorf("reason = %q, want %q", m.Reason, want)
			}
		})
	}
}

// The sender asked first, so the session ending meanwhile doesn't make it a failure.
func TestWithdrawalCodexCarriedOutUnansweredOutlastsItsSession(t *testing.T) {
	shortSettle(t)
	f := newFakeCodex(t)
	f.flag("drop", true)
	cx := &codex{log: slog.New(slog.DiscardHandler), poll: codexPoll}
	h := f.registration().Handle
	asked, ended, got := make(chan struct{}), make(chan struct{}), make(chan wire.State, 1)
	go func() {
		st, _ := cx.deliver(t.Context(), h, wire.Message{ID: "m1", Text: "hi", Sent: time.Now()}, false, func() {}, asked, func() (wire.Handle, bool) {
			select {
			case <-ended:
				return wire.Handle{}, false
			default:
				return h, true
			}
		})
		got <- st
	}()
	f.waitQueued()
	close(asked)
	f.waitFor("never took the message back", func() bool { return len(f.queue()) == 0 })
	close(ended)
	f.wantState(got, wire.StateWithdrawn)
}
