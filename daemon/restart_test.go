package daemon

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// startLosable starts a daemon whose broker answers 502, as a proxy does while it restarts, for as
// long as away is set.
func startLosable(t *testing.T) (h *harness, away *atomic.Bool) {
	t.Helper()
	shortStop(t)
	away = &atomic.Bool{}
	return startFronted(t, nil, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if away.Load() {
				http.Error(w, "bad gateway", http.StatusBadGateway)
				return
			}
			next.ServeHTTP(w, r)
		})
	}), away
}

func (h *harness) handedFile() string { return filepath.Join(h.dir, "handed.json") }

// waitHanded waits until handed.json does, or doesn't, contain text.
func (h *harness) waitHanded(t *testing.T, text string, want bool) {
	t.Helper()
	// Reading seldom: on Windows a file being read can't be replaced.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		data, _ := os.ReadFile(h.handedFile())
		if strings.Contains(string(data), text) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("handed.json = %s; want it to contain %q: %t", data, text, want)
		}
	}
}

func TestResultTheBrokerMissedIsReportedByTheNextDaemon(t *testing.T) {
	for name, c := range map[string]struct {
		receipt string
		want    wire.State
	}{
		"stopped before the receipt": {"", wire.StateUnconfirmed},
		"delivered":                  {"delivered", wire.StateDelivered},
		"held":                       {"held", wire.StateHeld},
		"denied":                     {"denied", wire.StateFailed},
	} {
		t.Run(name, func(t *testing.T) {
			longReceiptWait(t)
			h, away := startLosable(t)
			h.queue(t, "m1", "recv")
			h.gotOnly(t, "m1")
			away.Store(true)
			if c.receipt != "" {
				h.claude.receipt(c.receipt)
				h.waitHanded(t, `"`+string(c.want)+`"`, true)
			}
			h.stop()

			claudeReceiptWait = shortReceiptWait
			h.restart()
			// Long enough for a poll and a report to fail.
			time.Sleep(200 * time.Millisecond)
			away.Store(false)
			h.waitState(t, "m1", c.want)
			h.queue(t, "m2", "recv")
			h.gotOnly(t, "m2")
			h.waitState(t, "m2", wire.StateDelivered)
			if st, reason := h.state(t, "m1"); st != c.want {
				t.Errorf("state = %s (%s), want %s still", st, reason, c.want)
			}
			h.waitHanded(t, "m", false)
		})
	}
}

func TestOpenCodeResultTheBrokerMissedIsReportedByTheNextDaemon(t *testing.T) {
	for name, c := range map[string]struct {
		answered bool
		want     wire.State
	}{
		"stopped before the plugin answered": {false, wire.StateUnconfirmed},
		"delivered":                          {true, wire.StateDelivered},
	} {
		t.Run(name, func(t *testing.T) {
			shortPolls(t)
			openCodeResultWait = time.Minute
			h, away := startLosable(t)
			sid := h.openCode(t, "ses_a", "oc")
			h.queue(t, "m1", "oc")
			if d, ok := h.nextWithin(t, 5*time.Second, sid); !ok || d.ID != "m1" {
				t.Fatalf("delivery = %+v, %v", d, ok)
			}
			away.Store(true)
			if c.answered {
				h.result(t, wire.DeliveryResult{ID: "m1", State: wire.StateDelivered})
				h.waitHanded(t, `"delivered"`, true)
			}
			h.stop()
			h.restart()
			away.Store(false)
			h.waitState(t, "m1", c.want)
			h.queue(t, "m2", "oc")
			if d, ok := h.nextWithin(t, 5*time.Second, sid); !ok || d.ID != "m2" {
				t.Fatalf("delivery after the restart = %+v, %v, want m2", d, ok)
			}
			h.result(t, wire.DeliveryResult{ID: "m2", State: wire.StateDelivered})
			h.waitState(t, "m2", wire.StateDelivered)
		})
	}
}

func TestMessageNotHandedOverIsDeliveredAfterAStopWithTheBrokerAway(t *testing.T) {
	h, away := startLosable(t)
	h.claude.setStatus("busy")
	h.queue(t, "m1", "recv")
	// Long enough for the daemon to take it and be waiting for the session.
	time.Sleep(200 * time.Millisecond)
	away.Store(true)
	h.stop()
	h.claude.setStatus("idle")
	h.restart()
	away.Store(false)
	h.gotOnly(t, "m1")
	h.waitState(t, "m1", wire.StateDelivered)
}

// A daemon killed between handing a message over and having its result leaves only the mark, here as
// a release before results were kept wrote it.
func TestMessageAKilledDaemonHandedOverIsUnconfirmed(t *testing.T) {
	shortPolls(t)
	h := start(t)
	sid := h.openCode(t, "ses_a", "oc")
	pid, end := liveProcess(t)
	h.register(t, wire.Registration{ID: "r2", Title: "ending", Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: "ended", PID: pid}})
	h.waitListed(t, "ending")
	h.stop()
	h.queue(t, "m1", "recv")
	h.queue(t, "m2", "oc")
	h.queue(t, "m4", "ending")
	end()
	data, _ := json.Marshal(map[string]time.Time{"m1": time.Now(), "m2": time.Now(), "m4": time.Now()})
	if err := os.WriteFile(h.handedFile(), data, 0o600); err != nil {
		t.Fatal(err)
	}
	h.restart()
	for _, id := range []string{"m1", "m2", "m4"} {
		if m := h.waitState(t, id, wire.StateUnconfirmed); m.Reason != handedReason {
			t.Errorf("%s: reason = %q", id, m.Reason)
		}
	}
	h.queue(t, "m3", "recv")
	h.gotOnly(t, "m3")
	if d, ok := h.next(t, sid); ok {
		t.Errorf("a poll was given %s again", d.ID)
	}
}

// Codex takes a message off its queue once the turn has started, and records it only after hooks or a
// compaction have run, so a daemon that starts in between finds it in neither place.
func TestMessageACodexTurnIsStartingWithIsntQueuedAgain(t *testing.T) {
	for name, c := range map[string]struct {
		started bool
		shows   bool
		want    wire.State
	}{
		"recorded later": {started: true, shows: true, want: wire.StateDelivered},
		"no turn":        {want: wire.StateUnconfirmed},
	} {
		t.Run(name, func(t *testing.T) {
			shortSettle(t)
			f := newFakeCodex(t)
			h := f.startCodex(t)
			h.queue(t, "m1", "cx")
			it := f.waitQueued()
			h.stop()
			f.setQueue()
			if c.started {
				f.write(taskStarted)
			}
			looked := f.called("thread/queue/list")
			h.restart()
			f.waitFor("the next daemon never looked at the queue", func() bool { return f.called("thread/queue/list") > looked })
			if c.shows {
				time.Sleep(3 * codexSettle)
				if st, reason := h.state(t, "m1"); st != wire.StateQueued {
					t.Fatalf("state = %s (%s) before the turn showed its message", st, reason)
				}
				f.write(it.userMessage())
			}
			if m := h.waitState(t, "m1", c.want); c.want == wire.StateUnconfirmed && m.Reason != handedReason {
				t.Errorf("reason = %q", m.Reason)
			}
			if n := f.called("thread/queue/add"); n != 1 || len(f.queue()) != 0 {
				t.Errorf("queued %d times, queue = %+v, want once and empty", n, f.queue())
			}
		})
	}
}

func TestMessageLeftInCodexsQueueIsDeliveredOnceByTheNextDaemon(t *testing.T) {
	f := newFakeCodex(t)
	h := f.startCodex(t)
	h.queue(t, "m1", "cx")
	it := f.waitQueued()
	h.stop()
	looked := f.called("thread/queue/list")
	h.restart()
	f.waitFor("the next daemon never looked at the queue", func() bool { return f.called("thread/queue/list") > looked })
	f.startTurn(it)
	h.waitState(t, "m1", wire.StateDelivered)
	if n := f.called("thread/queue/add"); n != 1 {
		t.Errorf("queued %d times, want once", n)
	}
}

// Codex's app-server can take many seconds to start, and a message is certainly not with Codex until
// it has.
func TestStoppingBeforeCodexIsGivenAMessageLeavesItForTheNextDaemon(t *testing.T) {
	shortSettle(t)
	f := newFakeCodex(t)
	hold := filepath.Join(f.dir, "hold")
	if err := os.WriteFile(hold, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	h := f.startCodex(t)
	h.queue(t, "m1", "cx")
	f.waitFor("never looked at the queue", func() bool { return f.called("thread/queue/list") > 0 })
	h.stop()
	if err := os.Remove(hold); err != nil {
		t.Fatal(err)
	}
	h.restart()
	f.startTurn(f.waitQueued())
	h.waitState(t, "m1", wire.StateDelivered)
}

func TestUnreadableHandedFileStillDelivers(t *testing.T) {
	h := start(t)
	h.stop()
	if err := os.WriteFile(h.handedFile(), []byte(`{"m1":{"at":7}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	h.queue(t, "m1", "recv")
	h.restart()
	h.gotOnly(t, "m1")
	h.waitState(t, "m1", wire.StateDelivered)
}

func TestHandedIsBounded(t *testing.T) {
	h, err := loadHanded(filepath.Join(t.TempDir(), "handed.json"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range maxHanded {
		h.m[fmt.Sprint("old", i)] = handover{At: time.Now().Add(time.Duration(i-maxHanded) * time.Second)}
	}
	if err := h.keep("new", wire.StateUpdate{State: wire.StateFailed, Reason: strings.Repeat("x", 2*maxReason)}); err != nil {
		t.Fatal(err)
	}
	if len(h.m) != maxHanded || h.has("old0") || !h.has("old1") {
		t.Errorf("%d kept, old0 %t, old1 %t; want %d without only the oldest", len(h.m), h.has("old0"), h.has("old1"), maxHanded)
	}
	if got := len(h.results()["new"].Reason); got != maxReason {
		t.Errorf("reason kept is %d bytes, want %d", got, maxReason)
	}
}
