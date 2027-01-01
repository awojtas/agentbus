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
// one place, and handed remembers across a restart what was handed over (docs/api.md, Daemon).

// handedReason is why a message an earlier daemon was killed handing over is unconfirmed.
const handedReason = "an agentbus daemon stopped while handing it over, so whether it arrived isn't known"

// maxHanded bounds the messages handed keeps; past it the oldest are forgotten.
const maxHanded = 1000

// handed is the messages given to a harness, and the results of deliveries, that the broker hasn't
// taken a result for, kept in a file in the daemon's user-only directory. The next daemon reports the
// results, and neither delivers a message left without one again nor calls it withdrawn.
type handed struct {
	path string
	mu   sync.Mutex
	m    map[string]handover
}

type handover struct {
	// At is when the message was given to its harness, or its result came.
	At time.Time `json:"at"`
	// State is the latest result, empty until there is one. The broker keeps the last it is given, so
	// an earlier one needn't be kept.
	State  wire.State `json:"state,omitempty"`
	Reason string     `json:"reason,omitempty"`
}

// UnmarshalJSON also reads the bare time that releases before results were kept wrote.
func (o *handover) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		return json.Unmarshal(data, &o.At)
	}
	type plain handover
	return json.Unmarshal(data, (*plain)(o))
}

func loadHanded(path string) (*handed, error) {
	h := &handed{path: path, m: map[string]handover{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return h, nil
	} else if err != nil {
		return h, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	if err := json.Unmarshal(data, &h.m); err != nil || h.m == nil {
		h.m = map[string]handover{}
		return h, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	// One the broker settled itself, as when a person muted its thread, never gets a result here.
	maps.DeleteFunc(h.m, func(_ string, o handover) bool { return time.Since(o.At) > followFor })
	return h, nil
}

// add records id as given to its harness. It is called before the harness can have it.
func (h *handed) add(id string) error {
	if isNotice(id) {
		return nil
	}
	return h.put(id, handover{At: time.Now()})
}

// keep records id's latest result until remove, once the broker has it.
func (h *handed) keep(id string, u wire.StateUpdate) error {
	return h.put(id, handover{At: time.Now(), State: u.State, Reason: u.Reason[:min(len(u.Reason), maxReason)]})
}

func (h *handed) put(id string, o handover) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.m[id] = o
	for len(h.m) > maxHanded {
		oldest := id
		for k, v := range h.m {
			if v.At.Before(h.m[oldest].At) {
				oldest = k
			}
		}
		delete(h.m, oldest)
	}
	return h.saveLocked()
}

// results is each message's kept result.
func (h *handed) results() map[string]wire.StateUpdate {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[string]wire.StateUpdate{}
	for id, o := range h.m {
		if o.State != "" {
			out[id] = wire.StateUpdate{State: o.State, Reason: o.Reason}
		}
	}
	return out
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
		if !d.takeOffLocked(m.To, m.ID) {
			return // its delivery or takeBack has it
		}
	}
	d.seen[m.ID] = time.Time{}
	d.wg.Add(1)
	go d.takeBack(ctx, m)
}

// takeOffLocked takes message id off recipient's queue, and reports whether it was there. If its
// delivery is under way, that is asked to stop instead.
func (d *daemon) takeOffLocked(recipient, id string) bool {
	if asked, ok := d.asked[id]; ok {
		if asked != nil {
			close(asked)
			d.asked[id] = nil
		}
		return false
	}
	q := d.queues[recipient]
	i := slices.IndexFunc(q, func(x wire.Message) bool { return x.ID == id })
	if i < 0 {
		return false
	}
	d.queues[recipient] = slices.Concat(q[:i], q[i+1:])
	return true
}

// takeBack settles the withdrawal of m, which this daemon hasn't started to deliver but an earlier
// one may have.
func (d *daemon) takeBack(ctx context.Context, m wire.Message) {
	defer d.wg.Done()
	var unanswered string
	for backoff := d.reportBackoff; ; backoff = min(backoff*2, d.reportBackoffMax) {
		st, reason, err := d.recall(ctx, m, &unanswered)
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

// recall is what became of m. An error means that can't be told yet. unanswered is codex.recall's.
func (d *daemon) recall(ctx context.Context, m wire.Message, unanswered *string) (wire.State, string, error) {
	was := d.handed.has(m.ID)
	if r, ok := d.lookupBroker(m.To); ok && r.Harness == wire.HarnessCodex {
		return d.codex.recall(ctx, r.Handle, m.ID, was, unanswered)
	}
	if was || *unanswered != "" {
		return wire.StateUnconfirmed, handedReason, nil
	}
	return wire.StateWithdrawn, "", nil
}
