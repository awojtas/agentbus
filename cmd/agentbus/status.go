package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

// statusReport is what status found, up to the first check that failed, whose fix is Problem.
type statusReport struct {
	OK             bool   `json:"ok"`
	Host           string `json:"host,omitempty"`
	DaemonRelease  string `json:"daemonRelease,omitempty"`
	DaemonProtocol string `json:"daemonProtocol,omitempty"`
	CLIRelease     string `json:"cliRelease"`
	CLIProtocol    string `json:"cliProtocol"`
	Broker         bool   `json:"broker"`
	// BrokerHistory is absent when the broker is from a release before it reported one.
	BrokerHistory *wire.History `json:"brokerHistory,omitempty"`
	Session       string        `json:"session,omitempty"`
	Problem       string        `json:"problem,omitempty"`
}

// status checks, in the order each depends on the last, whether this session can send and receive:
// the daemon, the broker behind it, then this session's registration. It stops at the first that
// fails and says what to do about it.
func (c *cli) status(args []string) int {
	fs := c.flags("status", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	r := statusReport{CLIRelease: version, CLIProtocol: wire.ProtocolVersion}
	code := c.check(&r)
	r.OK = code == exitOK
	if c.json {
		if err := c.printJSON(r); err != nil {
			fmt.Fprintf(c.stderr, "agentbus status: %v\n", err)
			return exitRefused
		}
		return code
	}
	if r.Host != "" {
		rel := r.DaemonRelease
		if rel == "" {
			// A daemon from before it reported its release leaves it out.
			rel = "unknown"
		}
		fmt.Fprintf(c.stdout, "daemon   %s, agentbus %s, protocol %s (this CLI %s, %s)\n", r.Host, rel, r.DaemonProtocol, r.CLIRelease, r.CLIProtocol)
	}
	if r.Broker {
		history := ""
		if r.BrokerHistory != nil {
			history = ", history " + historySince(r.BrokerHistory)
		}
		fmt.Fprintf(c.stdout, "broker   reachable%s\n", history)
	}
	if r.Session != "" && r.OK {
		fmt.Fprintf(c.stdout, "session  %s\n", r.Session)
	}
	if r.Problem != "" {
		fmt.Fprintf(c.stderr, "agentbus status: %s\n", r.Problem)
	}
	return code
}

// check fills r as far as the checks pass, and on a failure sets r.Problem and returns its exit code.
func (c *cli) check(r *statusReport) int {
	fail := func(code int, format string, a ...any) int {
		r.Problem = fmt.Sprintf(format, a...)
		return code
	}
	hc, base, err := connect()
	switch {
	case errors.Is(err, local.ErrBlocked):
		return fail(exitRefused, "%v: allow this process to reach the daemon's socket, such as by turning on the sandbox's network access", err)
	case errors.Is(err, client.ErrNotRunning) || errors.Is(err, fs.ErrNotExist):
		return fail(exitNotRunning, "%v: start it", client.ErrNotRunning)
	case err != nil:
		return fail(exitRefused, "can't reach the daemon: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), endpoint.RequestTimeout)
	defer cancel()
	cl := client.New(hc, base)

	cfg, err := cl.Config(ctx)
	var we *wire.Error
	switch {
	case errors.Is(err, client.ErrNotRunning):
		return fail(exitNotRunning, "%v: start it", client.ErrNotRunning)
	case errors.As(err, &we) && we.Code == wire.ErrProtocol:
		// A daemon from before /v1/config answered any protocol.
		r.DaemonProtocol = daemonProtocol(ctx, cl)
		if m := protocolMismatch(r.DaemonProtocol); m != "" {
			return fail(exitRefused, "%s", m)
		}
		return fail(exitRefused, "the daemon refused this CLI's protocol %s: %s", wire.ProtocolVersion, we.Message)
	case err != nil:
		return fail(exitRefused, "the daemon didn't answer: %v", err)
	}
	r.Host, r.DaemonRelease, r.DaemonProtocol = cfg.Host, cfg.Release, cfg.Protocol
	if m := protocolMismatch(cfg.Protocol); m != "" {
		return fail(exitRefused, "%s", m)
	}

	sessions, err := cl.Sessions(ctx)
	if err != nil {
		return fail(exitRefused, "the daemon on %s can't reach the broker (%v): check the broker is up and the daemon's broker address and token",
			cfg.Host, err)
	}
	r.Broker = true
	// The smallest read that carries the history start. Without it status still says what it can.
	if page, err := cl.Threads(ctx, "", "", 1); err == nil {
		r.BrokerHistory = page.History
	}

	me := caller(cfg, c.env)
	if me == "" {
		return fail(exitRefused, "this process has no session identity, since none of %s is set: run it from inside an agent session",
			strings.Join(cfg.IdentityVars, ", "))
	}
	for _, s := range sessions {
		if s.Host != cfg.Host || s.ID != me {
			continue
		}
		r.Session = s.Host + "/" + s.Title
		if s.Status == wire.StatusGone {
			return fail(exitRefused, "this session, %s, has ended: restart it so its SessionStart hook registers it again", r.Session)
		}
		return exitOK
	}
	return fail(exitRefused, "this session isn't registered on %s: its SessionStart hook didn't run; restart the session, or run agentbus register",
		cfg.Host)
}
