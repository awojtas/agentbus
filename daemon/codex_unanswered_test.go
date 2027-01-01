package daemon

import (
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
	f.flag("die", true)
	h := f.startCodex(t)
	h.queue(t, "m1", "cx")
	f.waitQueued()
	f.setQueue()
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
	f.flag("down", false)
	updated := f.called("thread/queue/update")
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
