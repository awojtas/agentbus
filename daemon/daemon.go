// Package daemon is agentbus's per-host daemon: it registers this host's sessions with the broker,
// serves the Local API (docs/api.md) to the CLI, and delivers the broker's messages to its sessions
// through each harness's adapter.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"github.com/awojtas/agentbus/client"
	"github.com/awojtas/agentbus/local"
	"github.com/awojtas/agentbus/wire"
)

const (
	// syncEvery is how often the daemon reports its sessions, so the broker sees ended ones go.
	syncEvery = 30 * time.Second
	// idlePoll is how often a delivery waiting for its recipient to be idle looks again.
	idlePoll = time.Second
	// seenFor is how long a message handed to a delivery is remembered, so a poll answered before
	// its result reached the broker doesn't deliver it twice.
	seenFor = time.Hour
	// maxTitle bounds a registered title.
	maxTitle = 200
)

// Config is what the daemon's host gives it.
type Config struct {
	// Host is this host's name, as the broker lists its sessions.
	Host string
	// IdentityVars are the environment variables a session's identity is read from, the host's
	// own first (docs/api.md, Local API).
	IdentityVars []string
	Broker       *client.Broker
	// Log defaults to slog.Default.
	Log *slog.Logger
}

// Run runs the daemon until ctx ends. It refuses to start while another daemon holds this host's
// lock.
func Run(ctx context.Context, cfg Config) error {
	dir, err := local.Dir()
	if err != nil {
		return err
	}
	cdir, err := claudeDir()
	if err != nil {
		return err
	}
	return run(ctx, cfg, dir, cdir)
}

type daemon struct {
	cfg    Config
	log    *slog.Logger
	reg    *registry
	claude *claude
	// syncNow asks the sync loop to report at once.
	syncNow chan struct{}
	// syncMu runs one report at a time, each from a snapshot taken under it, so an older snapshot
	// can't reach the broker after a newer one and mark a new session gone.
	syncMu sync.Mutex

	mu      sync.Mutex
	seen    map[string]time.Time
	queues  map[string][]wire.Message
	running map[string]bool
	wg      sync.WaitGroup
}

func run(ctx context.Context, cfg Config, dir, claudeConfigDir string) error {
	if cfg.Host == "" || cfg.Broker == nil || len(cfg.IdentityVars) == 0 {
		return errors.New("agentbus daemon: Host, Broker and IdentityVars are required")
	}
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	lock, err := local.Lock(dir)
	if err != nil {
		return err
	}
	defer lock.Close()

	reg, err := loadRegistry(filepath.Join(dir, "registry.json"))
	if err != nil {
		log.Warn("agentbus: registry", "err", err)
	}
	d := &daemon{
		cfg: cfg, log: log, reg: reg,
		syncNow: make(chan struct{}, 1),
		seen:    map[string]time.Time{}, queues: map[string][]wire.Message{}, running: map[string]bool{},
	}
	d.claude = &claude{
		dir: claudeConfigDir, receiptPath: claudeReceiptPath(dir), log: log,
		late: d.report, waiting: map[string]chan receipt{},
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := d.claude.listen(ctx); err != nil {
		return err
	}
	ln, err := local.Listen(dir)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: d.handler(), ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	go d.syncLoop(ctx)
	go d.pollLoop(ctx)
	log.Info("agentbus: daemon running", "dir", dir, "host", cfg.Host)

	select {
	case <-ctx.Done():
	case err = <-served:
		cancel()
	}
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	srv.Shutdown(shutdown)
	d.wg.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

// status is a registered session's state, from its harness.
func (d *daemon) status(r wire.Registration) wire.SessionStatus {
	if r.Harness == wire.HarnessClaude {
		return d.claude.status(r.Handle)
	}
	// Phase 2 delivers to Claude Code only; other harnesses are listed while their process lives.
	if r.Handle.PID != 0 && !alive(r.Handle.PID) {
		return wire.StatusGone
	}
	return wire.StatusIdle
}

// sync drops sessions that have ended and reports the rest to the broker.
func (d *daemon) sync(ctx context.Context) error {
	d.syncMu.Lock()
	defer d.syncMu.Unlock()
	var reports []wire.Report
	var gone []string
	for _, r := range d.reg.all() {
		st := d.status(r)
		if st == wire.StatusGone {
			gone = append(gone, r.ID)
			continue
		}
		reports = append(reports, wire.Report{
			ID: r.ID, Title: r.Title, Group: r.Group, Harness: r.Harness, ParentID: r.ParentID, Status: st,
		})
	}
	if _, err := d.reg.remove(gone...); err != nil {
		d.log.Warn("agentbus: saving the registry", "err", err)
	}
	return d.cfg.Broker.Sync(ctx, d.cfg.Host, reports)
}

func (d *daemon) syncLoop(ctx context.Context) {
	t := time.NewTicker(syncEvery)
	defer t.Stop()
	failing := false
	for {
		if err := d.sync(ctx); err != nil && ctx.Err() == nil {
			if !failing {
				d.log.Warn("agentbus: reporting sessions to the broker", "err", err)
			}
			failing = true
		} else {
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-d.syncNow:
		}
	}
}

func (d *daemon) requestSync() {
	select {
	case d.syncNow <- struct{}{}:
	default:
	}
}

// pollLoop long-polls the broker for this host's queued messages and hands each to its recipient's
// queue.
func (d *daemon) pollLoop(ctx context.Context) {
	since := ""
	backoff := time.Second
	for ctx.Err() == nil {
		msgs, ver, err := d.cfg.Broker.Pending(ctx, d.cfg.Host, since)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			d.log.Warn("agentbus: polling the broker", "err", err, "retry", backoff)
			sleep(ctx, backoff)
			backoff = min(backoff*2, 30*time.Second)
			since = ""
			continue
		}
		backoff = time.Second
		since = ver
		d.enqueue(ctx, msgs)
	}
}

func (d *daemon) enqueue(ctx context.Context, msgs []wire.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for id, t := range d.seen {
		if now.Sub(t) > seenFor {
			delete(d.seen, id)
		}
	}
	for _, m := range msgs {
		if _, ok := d.seen[m.ID]; ok {
			continue
		}
		d.seen[m.ID] = now
		d.queues[m.To] = append(d.queues[m.To], m)
		if !d.running[m.To] {
			d.running[m.To] = true
			d.wg.Add(1)
			go d.deliverAll(ctx, m.To)
		}
	}
}

// deliverAll delivers recipient's queue in order, one message at a time.
func (d *daemon) deliverAll(ctx context.Context, recipient string) {
	defer d.wg.Done()
	for {
		d.mu.Lock()
		q := d.queues[recipient]
		if len(q) == 0 || ctx.Err() != nil {
			delete(d.queues, recipient)
			delete(d.running, recipient)
			d.mu.Unlock()
			return
		}
		m := q[0]
		d.queues[recipient] = q[1:]
		d.mu.Unlock()

		st, reason := d.deliver(ctx, m)
		if ctx.Err() != nil && st == wire.StateQueued {
			// Stopping: leave it queued at the broker for the next daemon, and let it deliver again.
			d.mu.Lock()
			delete(d.seen, m.ID)
			d.mu.Unlock()
			continue
		}
		d.report(m.ID, st, reason)
	}
}

// deliver waits for m's recipient to be idle, then delivers through its harness. It returns
// StateQueued only when ctx ends first.
func (d *daemon) deliver(ctx context.Context, m wire.Message) (wire.State, string) {
	for {
		r, ok := d.reg.get(m.To)
		if !ok {
			return wire.StateFailed, "the session isn't registered on " + d.cfg.Host
		}
		if r.Harness != wire.HarnessClaude {
			return wire.StateFailed, fmt.Sprintf("agentbus can't deliver to %s sessions yet", r.Harness)
		}
		switch d.claude.status(r.Handle) {
		case wire.StatusGone:
			return wire.StateFailed, "the session has ended"
		case wire.StatusIdle:
			return d.claude.deliver(ctx, r.Handle, m)
		}
		if !sleep(ctx, idlePoll) {
			return wire.StateQueued, ""
		}
	}
}

// report records a delivery result at the broker, retrying until it lands or the daemon stops: the
// result is what keeps the broker from handing the message out again.
func (d *daemon) report(id string, st wire.State, reason string) {
	go func() {
		backoff := time.Second
		for attempt := 0; ; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := d.cfg.Broker.SetState(ctx, id, wire.StateUpdate{State: st, Reason: reason})
			cancel()
			var we *wire.Error
			if err == nil || errors.As(err, &we) {
				if err != nil {
					d.log.Warn("agentbus: broker refused a delivery result", "id", id, "state", st, "err", err)
				}
				return
			}
			if attempt == 10 {
				d.log.Error("agentbus: giving up reporting a delivery result", "id", id, "state", st, "err", err)
				return
			}
			time.Sleep(backoff)
			backoff = min(backoff*2, time.Minute)
		}
	}()
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
