package daemon

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// openCodePollWait bounds how long a plugin's poll waits for a message; the plugin's own request
// timeout is longer. openCodeResultWait bounds how long a message handed to a plugin waits for its
// result. Tests shorten them.
var (
	openCodePollWait   = 25 * time.Second
	openCodeResultWait = 30 * time.Second
	// openCodeRestartWait is how long OpenCode's background service may be away before its sessions
	// have ended: long enough to update and restart it.
	openCodeRestartWait = time.Minute
)

const (
	// maxPolled bounds the sessions one poll lists.
	maxPolled = 1000
	// maxReason bounds the reason a plugin reports, which may quote OpenCode's error.
	maxReason = 1000
)

// openCode delivers to OpenCode sessions through agentbus's plugin. One OpenCode process holds
// several sessions and the plugin is the only thing that sees which are idle, so the plugin polls
// with its idle sessions and the daemon hands each message to exactly one poll that lists its
// recipient (docs/api.md, OpenCode).
type openCode struct {
	// changed is called when a poll changes a session's status, so the broker lists it.
	changed func()
	// hand is called with a message's ID before a poll is given it, and unhand when the plugin hands
	// it back.
	hand, unhand func(id string)

	mu sync.Mutex
	// offers holds the message waiting for each session, by OpenCode session ID. deliverAll delivers
	// one message per recipient at a time, so there is at most one.
	offers map[string]*offer
	// wake is closed, and replaced, when an offer is made or handed back.
	wake chan struct{}
	// idle is each OpenCode process's idle sessions, from its latest poll.
	idle map[int]map[string]bool
	// died is when each background service that sessions are still registered to was first found dead.
	died map[int]time.Time
}

type offer struct {
	m wire.Message
	// d has its text once a poll takes it, so the text says how old the message is then.
	d wire.Delivery
	// claimed is when a poll took it; zero while it waits for one.
	claimed time.Time
	result  chan wire.DeliveryResult
}

func newOpenCode(changed func(), hand, unhand func(string)) *openCode {
	return &openCode{changed: changed, hand: hand, unhand: unhand, offers: map[string]*offer{}, wake: make(chan struct{}), idle: map[int]map[string]bool{}, died: map[int]time.Time{}}
}

// status is idle or busy as the session's process last polled, and idle before its first poll. A
// session whose background service has just died is busy, so its messages wait for the service.
func (o *openCode) status(h wire.Handle) wire.SessionStatus {
	o.mu.Lock()
	defer o.mu.Unlock()
	if h.PID != 0 && !alive(h.PID) {
		delete(o.idle, h.PID)
		if !h.OpenCodeService {
			return wire.StatusGone
		}
		died, ok := o.died[h.PID]
		if !ok {
			died = time.Now()
			o.died[h.PID] = died
		}
		if time.Since(died) >= openCodeRestartWait {
			return wire.StatusGone
		}
		return wire.StatusBusy
	}
	delete(o.died, h.PID)
	if idle, ok := o.idle[h.PID]; ok && !idle[h.OpenCodeSession] {
		return wire.StatusBusy
	}
	return wire.StatusIdle
}

// deliver offers m to the next poll that lists the session as idle, and waits for the
// plugin's result. live reports whether the session is still registered and running; while no poll
// has taken the message, a session that ends fails it. It returns StateQueued only when ctx ends
// before a poll takes the message, or once the plugin has handed it back. asked closes when the
// sender takes the message back, which works while no poll has it.
func (o *openCode) deliver(ctx context.Context, h wire.Handle, m wire.Message, asked <-chan struct{}, live func() bool) (wire.State, string) {
	if h.OpenCodeSession == "" {
		// Registrations from before the plugin needn't carry it, so it isn't required.
		return wire.StateFailed, "the session registered no OpenCode session ID"
	}
	of := &offer{m: m, d: wire.Delivery{ID: m.ID, Session: h.OpenCodeSession}, result: make(chan wire.DeliveryResult, 1)}
	o.mu.Lock()
	o.offers[of.d.Session] = of
	o.wakeLocked()
	o.mu.Unlock()
	defer o.withdraw(of)

	tick := time.NewTicker(min(idlePoll, openCodeResultWait/2))
	defer tick.Stop()
	withdrawn := false
	for {
		select {
		case <-asked:
			asked, withdrawn = nil, true
			if o.recall(of) {
				return wire.StateWithdrawn, ""
			}
		case r := <-of.result:
			if r.State != wire.StateQueued {
				return r.State, r.Reason
			}
			o.unhand(m.ID)
			if withdrawn {
				return wire.StateWithdrawn, ""
			}
			o.mu.Lock()
			of.claimed = time.Time{}
			o.wakeLocked()
			o.mu.Unlock()
		case <-ctx.Done():
			if !o.withdraw(of) {
				return wire.StateQueued, ""
			}
			select {
			case r := <-of.result:
				return r.State, r.Reason
			default:
				return wire.StateUnconfirmed, "the daemon stopped before OpenCode confirmed the delivery"
			}
		case <-tick.C:
			o.mu.Lock()
			claimed := of.claimed
			o.mu.Unlock()
			switch {
			case !claimed.IsZero() && time.Since(claimed) > openCodeResultWait:
				return wire.StateUnconfirmed, "OpenCode's agentbus plugin didn't report the delivery"
			case claimed.IsZero() && !live():
				return wire.StateFailed, "the session has ended"
			}
		}
	}
}

// withdraw takes of back, so no poll can take it from now on, and reports whether one already had.
func (o *openCode) withdraw(of *offer) (taken bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.offers[of.d.Session] == of {
		delete(o.offers, of.d.Session)
	}
	return !of.claimed.IsZero()
}

// recall takes of back unless a poll has it, whose result then settles it, and reports whether it did.
func (o *openCode) recall(of *offer) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !of.claimed.IsZero() {
		return false
	}
	delete(o.offers, of.d.Session)
	return true
}

func (o *openCode) wakeLocked() {
	close(o.wake)
	o.wake = make(chan struct{})
}

// next records which of pid's sessions are idle and hands back the first message waiting for one
// of them, waiting up to openCodePollWait for one. Each message goes to one poll only.
func (o *openCode) next(ctx context.Context, p wire.DeliveryPoll) (wire.Delivery, bool) {
	idle := make(map[string]bool, len(p.Idle))
	for _, s := range p.Idle {
		idle[s] = true
	}
	o.mu.Lock()
	prev, seen := o.idle[p.PID]
	o.idle[p.PID] = idle
	o.mu.Unlock()
	if !seen || !maps.Equal(prev, idle) {
		o.changed()
	}

	timer := time.NewTimer(openCodePollWait)
	defer timer.Stop()
	for {
		o.mu.Lock()
		for _, s := range p.Idle {
			if of := o.offers[s]; of != nil && of.claimed.IsZero() {
				if ctx.Err() != nil {
					// The poll's caller has gone, so it couldn't be handed the message.
					o.mu.Unlock()
					return wire.Delivery{}, false
				}
				of.claimed = time.Now()
				of.d.Text = frame(of.m, sentAt(of.m.Sent, of.claimed))
				d := of.d
				o.mu.Unlock()
				o.hand(d.ID)
				return d, true
			}
		}
		wake := o.wake
		o.mu.Unlock()
		select {
		case <-wake:
		case <-timer.C:
			return wire.Delivery{}, false
		case <-ctx.Done():
			return wire.Delivery{}, false
		}
	}
}

// result passes a plugin's result to the delivery waiting on it. It reports false when no poll
// holds that message, as when the delivery has already timed out.
func (o *openCode) result(r wire.DeliveryResult) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, of := range o.offers {
		if of.d.ID == r.ID && !of.claimed.IsZero() {
			select {
			case of.result <- r:
			default:
				return false
			}
			return true
		}
	}
	return false
}
