package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

const unknownReason = "the session isn't registered on h1"

func (h *harness) wantFailed(t *testing.T, reason string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if m := h.waitState(t, id, wire.StateFailed); m.Reason != reason {
			t.Errorf("%s failed with %q, want %q", id, m.Reason, reason)
		}
	}
}

func TestEveryMessageWaitingForAnEndedSessionSaysItEnded(t *testing.T) {
	h := start(t)
	h.claude.setStatus("busy")
	ids := []string{"m1", "m2", "m3"}
	for _, id := range ids {
		h.queue(t, id, "recv")
	}
	h.claude.end()
	h.wantFailed(t, "the session has ended", ids...)
}

func TestAMessageForASessionNeverKnownHereSaysItIsntRegistered(t *testing.T) {
	h := start(t)
	h.stop()
	// Reported for this host, but not by this daemon.
	err := h.bus.Sync(context.Background(), "h1", []wire.Report{
		{ID: "s1", Title: "sender", Harness: wire.HarnessOther, Status: wire.StatusIdle},
		{ID: "x1", Title: "stranger", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.queue(t, "m1", "stranger")
	h.restart()
	h.wantFailed(t, unknownReason, "m1")
}

// A session the host lists isn't in the registry, so only what was reported tells the next daemon of it.
func TestAListedSessionGoneAtARestart(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"no longer listed":         {nil, "the session has ended"},
		"the host can't list them": {errors.New("no answer"), unknownReason},
	} {
		t.Run(name, func(t *testing.T) {
			var down atomic.Bool
			h := startWith(t, func(context.Context) ([]wire.Registration, error) {
				if down.Load() {
					return nil, tc.err
				}
				return []wire.Registration{{ID: "l1", Title: "listed", Harness: wire.HarnessOther}}, nil
			})
			h.waitListed(t, "listed")
			h.stop()
			h.queue(t, "m1", "listed")
			down.Store(true)
			h.restart()
			h.wantFailed(t, tc.want, "m1")
		})
	}
}

func TestReportedIsBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reported.json")
	r, err := loadReported(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range maxReported {
		r.m[fmt.Sprint("old", i)] = time.Now().Add(time.Duration(i-maxReported) * time.Second)
	}
	// old0 is still running, so old1 is the one longest gone.
	if err := r.add([]session{{Broker: "old0"}, {Broker: "new"}}); err != nil {
		t.Fatal(err)
	}
	if r, err = loadReported(path); err != nil {
		t.Fatal(err)
	}
	if len(r.m) != maxReported || !r.has("old0") || r.has("old1") || !r.has("new") {
		t.Errorf("%d kept, old0 %t, old1 %t, new %t; want %d without only old1",
			len(r.m), r.has("old0"), r.has("old1"), r.has("new"), maxReported)
	}
}

func TestUnreadableReportedFileStartsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reported.json")
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := loadReported(path)
	if err == nil {
		t.Error("an unreadable file wasn't reported")
	}
	if err := r.add([]session{{Broker: "a"}}); err != nil || !r.has("a") {
		t.Errorf("add = %v, has %t; want it usable", err, r.has("a"))
	}
}
