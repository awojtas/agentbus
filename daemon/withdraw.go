package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/wire"
)

// A sender can take back a message only while it certainly hasn't reached its recipient, and only
// this daemon can tell. So each delivery decides between handing its message over and giving it up in
// one place, and handed remembers across a crash what was handed over (docs/api.md, Daemon).

// handedReason is why a message withdrawn after a daemon was killed handing it over is unconfirmed.
const handedReason = "an agentbus daemon stopped while handing it over, so whether it arrived isn't known"

// handed is the messages given to a harness whose results the broker hasn't taken, with when each
// was given, kept in a file in the daemon's user-only directory. A daemon killed in between leaves its
// message there, so the next one doesn't call it withdrawn.
type handed struct {
	path string
	mu   sync.Mutex
	m    map[string]time.Time
}

func loadHanded(path string) (*handed, error) {
	h := &handed{path: path, m: map[string]time.Time{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return h, nil
	} else if err != nil {
		return h, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	if err := json.Unmarshal(data, &h.m); err != nil || h.m == nil {
		h.m = map[string]time.Time{}
		return h, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	// One the broker settled itself, as when a person muted its thread, never gets a result here.
	maps.DeleteFunc(h.m, func(_ string, at time.Time) bool { return time.Since(at) > followFor })
	return h, nil
}

// add records id as given to its harness. It is called before the harness can have it.
func (h *handed) add(id string) error {
	if isNotice(id) {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.m[id] = time.Now()
	return h.saveLocked()
}

// remove forgets id: the broker has its result, or its harness never had it after all.
func (h *handed) remove(id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.m[id]; !ok {
		return nil
	}
	delete(h.m, id)
	return h.saveLocked()
}

func (h *handed) has(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.m[id]
	return ok
}

func (h *handed) saveLocked() error {
	data, err := json.Marshal(h.m)
	if err != nil {
		return err
	}
	return endpoint.WriteAtomic(h.path, data)
}

func (d *daemon) hand(id string) {
	if err := d.handed.add(id); err != nil {
		d.log.Warn("agentbus: saving the messages handed over", "err", err)
	}
}

func (d *daemon) unhand(id string) {
	if err := d.handed.remove(id); err != nil {
		d.log.Warn("agentbus: saving the messages handed over", "err", err)
	}
}

// withdrawLocked acts on the sender's request to take m back. A delivery under way is told, and
// decides itself; a message no delivery has started is taken off its recipient's queue, whatever is
// ahead of it there. One that already has a result is left to it.
func (d *daemon) withdrawLocked(ctx context.Context, m wire.Message) {
	if at, ok := d.seen[m.ID]; ok {
		if !at.IsZero() {
			return
		}
		if asked, ok := d.asked[m.ID]; ok {
			if asked != nil {
				close(asked)
				d.asked[m.ID] = nil
			}
			return
		}
		q := d.queues[m.To]
		i := slices.IndexFunc(q, func(x wire.Message) bool { return x.ID == m.ID })
		if i < 0 {
			return // takeBack has it
		}
		d.queues[m.To] = slices.Concat(q[:i], q[i+1:])
	}
	d.seen[m.ID] = time.Time{}
	d.wg.Add(1)
	go d.takeBack(ctx, m)
}

// takeBack settles the withdrawal of m, which this daemon hasn't started to deliver but an earlier
// one may have.
func (d *daemon) takeBack(ctx context.Context, m wire.Message) {
	defer d.wg.Done()
	for backoff := d.reportBackoff; ; backoff = min(backoff*2, d.reportBackoffMax) {
		st, reason, err := d.recall(ctx, m)
		if err == nil {
			d.delivered(m.ID, st, reason)
			return
		}
		if ctx.Err() == nil {
			d.log.Warn("agentbus: retrying a withdrawal", "id", m.ID, "err", err, "retry", backoff)
		}
		if !sleep(ctx, backoff) {
			// Stopping: the broker keeps the request for the next daemon.
			d.mu.Lock()
			delete(d.seen, m.ID)
			d.mu.Unlock()
			return
		}
	}
}

// recall is what became of m. An error means that can't be told yet.
func (d *daemon) recall(ctx context.Context, m wire.Message) (wire.State, string, error) {
	was := d.handed.has(m.ID)
	if r, ok := d.lookupBroker(m.To); ok && r.Harness == wire.HarnessCodex {
		return d.codex.recall(ctx, r.Handle, m.ID, was)
	}
	if was {
		return wire.StateUnconfirmed, handedReason, nil
	}
	return wire.StateWithdrawn, "", nil
}
