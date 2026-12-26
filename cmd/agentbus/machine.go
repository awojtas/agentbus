package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/opencode"
	"github.com/awojtas/agentbus/v3/internal/setup"
	"github.com/awojtas/agentbus/v3/internal/standalone"
	"github.com/awojtas/agentbus/v3/wire"
)

// Tests replace these, which reach the service manager, the user's harness configuration and the
// terminal.
var (
	installService   = standalone.InstallService
	uninstallService = standalone.UninstallService
	serviceCurrent   = standalone.ServiceCurrent
	serviceInstalled = standalone.ServiceInstalled
	stopsAtLogout    = standalone.StopsAtLogout
	setupHarnesses   = setup.Install
	undoHarnesses    = setup.Undo
	isTerminal       = func(r io.Reader) bool {
		f, ok := r.(*os.File)
		if !ok {
			return false
		}
		st, err := f.Stat()
		return err == nil && st.Mode()&os.ModeCharDevice != 0
	}
)

// brokerPort is the port the broker service serves on; tests replace it.
var brokerPort = standalone.Port

// startWait bounds how long setup waits for a service it started to answer.
const startWait = 20 * time.Second

// setupReport is what setup found and did; Broker, Daemon and Joined are empty where a host runs
// the daemon.
type setupReport struct {
	Role    string       `json:"role,omitempty"`
	Broker  string       `json:"broker,omitempty"`
	Joined  string       `json:"joined,omitempty"`
	Host    string       `json:"host,omitempty"`
	URL     string       `json:"url,omitempty"`
	Daemon  string       `json:"daemon,omitempty"`
	Token   string       `json:"token,omitempty"`
	Harness []setup.Step `json:"harnesses"`
	Warning string       `json:"warning,omitempty"`
	// OpenCodeWarning is why OpenCode's sessions can't be reached, when its version doesn't work with
	// the plugin.
	OpenCodeWarning string `json:"openCodeWarning,omitempty"`
	Logout          string `json:"logout,omitempty"`
}

const (
	already   = "already done"
	started   = "installed and started"
	restarted = "restarted"
	joinedNow = "joined"
)

// setupMachine makes this machine the broker (role "broker") or a workstation, asking which when
// role is "" and it can't tell.
func (c *cli) setupMachine(role, token, host string, given brokerChoices) int {
	cfg, err := standalone.LoadDaemon()
	joined := err == nil
	if err != nil && !errors.Is(err, standalone.ErrNotJoined) {
		return c.refuse("setup", err)
	}
	if role == "" {
		switch {
		case joined && serviceInstalled("broker"):
			role = "broker"
		case joined:
			role = "workstation"
		case probe(daemonServesAny):
			// A host, such as Spammy, runs this workstation's daemon: only the harnesses are setup's.
			return c.finish(setupReport{})
		case isTerminal(c.stdin):
			if role, token, err = c.ask(); err != nil {
				return c.refuse("setup", err)
			}
		default:
			fmt.Fprintln(c.stderr, "agentbus setup: say what this machine is: `agentbus setup broker` on the machine every workstation reaches, `agentbus setup workstation <token>` on the others")
			return exitUsage
		}
	}
	r := setupReport{Role: role}

	var j standalone.Join
	if role == "broker" {
		// The daemon pins the broker's certificate rather than checking its name, so this machine's
		// own daemon reaches its broker on loopback, whatever the network does.
		if j, err = standalone.BrokerJoin(fmt.Sprintf("https://127.0.0.1:%d", brokerPort)); err != nil {
			return c.refuse("setup", err)
		}
		// What setup broker was last given stands until it is given again, so a bare rerun neither
		// resets the retention, restarting the broker, nor changes the token.
		choices, err := loadBrokerChoices()
		if err != nil {
			return c.refuse("setup", err)
		}
		if given.URL != "" {
			choices.URL = given.URL
		}
		if given.Keep != nil {
			choices.Keep = given.Keep
		}
		keep := keepFlag(broker.DefaultRetention)
		if choices.Keep != nil {
			keep = *choices.Keep
		}
		if r.Broker, err = c.ensure("broker", brokerServiceFlags(keep), false, func(ctx context.Context) bool { return standalone.Check(ctx, j) == nil }); err != nil {
			return c.refuse("setup", err)
		}
		pubURL := choices.URL
		if pubURL == "" {
			h, err := os.Hostname()
			if err != nil {
				return c.refuse("setup", err)
			}
			pubURL = fmt.Sprintf("https://%s:%d", h, brokerPort)
		}
		pub, err := standalone.BrokerJoin(pubURL)
		if err != nil {
			return c.refuse("setup", err)
		}
		if err := saveBrokerChoices(choices); err != nil {
			return c.refuse("setup", err)
		}
		r.Token = pub.String()
		if joined && cfg.Token == j.Token && cfg.Cert == j.Cert {
			j = cfg.Join // joined to this broker already, under whichever URL
		}
	} else {
		switch {
		case token != "":
		case joined:
			token = cfg.Join.String()
		case isTerminal(c.stdin):
			if token, err = c.prompt("Paste the token `agentbus setup broker` printed on the broker's machine: "); err != nil {
				return c.refuse("setup", err)
			}
		default:
			fmt.Fprintln(c.stderr, "agentbus setup: a workstation needs the broker's token: `agentbus setup workstation <token>`")
			return exitUsage
		}
		if j, err = standalone.ParseJoin(token); err != nil {
			return c.refuse("setup", err)
		}
	}

	switch {
	case host != "":
	case joined:
		host = cfg.Host
	default:
		if host, err = standalone.HostName(); err != nil {
			return c.refuse("setup", err)
		}
	}
	r.Host, r.URL, r.Joined = host, j.URL, already
	rejoin := !joined || cfg.Host != host || cfg.Join != j
	if rejoin {
		ctx, cancel := context.WithTimeout(context.Background(), joinCheckWait)
		err := standalone.Check(ctx, j)
		cancel()
		if err != nil {
			return c.refuse("setup", errors.New(brokerProblem(err, wire.ProtocolVersion, j.URL)))
		}
		if err := standalone.SaveDaemon(standalone.DaemonConfig{Host: host, Join: j}); err != nil {
			return c.refuse("setup", err)
		}
		r.Joined = joinedNow
	}
	// A running daemon reads its configuration only when it starts, so a new join restarts it.
	if r.Daemon, err = c.ensure("daemon", nil, rejoin, func(ctx context.Context) bool { return daemonServes(ctx, host) }); err != nil {
		return c.refuse("setup", err)
	}
	if err := daemonReachesBroker(j.URL); err != nil {
		return c.refuse("setup", err)
	}
	return c.finish(r)
}

// finish sets up the harnesses and prints what setup did.
func (c *cli) finish(r setupReport) int {
	steps, err := setupHarnesses()
	r.Harness = nonNil(steps)
	var werr error
	r.Warning, werr = setup.PathWarning(steps)
	err = errors.Join(err, werr)
	for _, s := range steps {
		if s.Harness == "OpenCode" {
			r.OpenCodeWarning = opencode.VersionWarning(s.Version)
		}
	}
	if r.Joined != "" {
		r.Logout = logoutWarning()
	}
	if c.json {
		if perr := c.printJSON(r); perr != nil {
			return c.refuse("setup", perr)
		}
	} else {
		if r.Broker != "" {
			fmt.Fprintf(c.stdout, "broker: %s\n", r.Broker)
		}
		if r.Joined != "" {
			fmt.Fprintf(c.stdout, "join: %s, %s as %s\ndaemon: %s\n", r.Joined, r.URL, r.Host, r.Daemon)
		}
		c.printSteps(steps, false, r.Warning, r.OpenCodeWarning)
		if r.Token != "" {
			fmt.Fprintf(c.stdout, "\nOn each workstation, run this (the token is a password: anyone holding it can read and send messages):\n\n  agentbus setup workstation %s\n", r.Token)
		}
		if r.Logout != "" {
			fmt.Fprintf(c.stdout, "\nWarning: %s\n", r.Logout)
		}
	}
	if err != nil {
		return c.refuse("setup", err)
	}
	return exitOK
}

// logoutWarning names the services on this machine that stop when the user logs out, and how to keep
// them running; it is empty when they don't stop.
func logoutWarning() string {
	username, stops := stopsAtLogout()
	if !stops {
		return ""
	}
	what := "the daemon on this machine stops when you log out"
	if serviceInstalled("broker") {
		what = "the broker and daemon on this machine stop when you log out, which stops messaging on every workstation"
	}
	return fmt.Sprintf("%s. To prevent that, turn lingering on: sudo loginctl enable-linger %s", what, username)
}

// brokerChoices are what setup broker was given, kept in the broker's folder. Unset is the default.
type brokerChoices struct {
	URL  string    `json:"url,omitempty"`
	Keep *keepFlag `json:"keep,omitempty"`
}

func brokerChoicesPath() (string, error) {
	dir, err := standalone.Dir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "broker-setup.json"), nil
}

func loadBrokerChoices() (brokerChoices, error) {
	var b brokerChoices
	path, err := brokerChoicesPath()
	if err != nil {
		return b, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return b, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &b)
	}
	if err != nil {
		return b, fmt.Errorf("%s: %w", path, err)
	}
	return b, nil
}

func saveBrokerChoices(b brokerChoices) error {
	path, err := brokerChoicesPath()
	if err != nil {
		return err
	}
	data, err := json.Marshal(b)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

// setupUndo removes what setup installed: the harnesses' set-up, the services and the join. It
// keeps the broker's keys, so a broker set up again takes the tokens workstations already hold, and
// its messages. While there are messages it keeps the broker's remembered flags too: set up again
// without its --keep, the broker would prune them to the default retention at once.
func (c *cli) setupUndo() int {
	steps, err := undoHarnesses()
	if uerr := uninstallService("daemon"); uerr != nil {
		err = errors.Join(err, uerr)
	}
	// After the daemon, which would report them again, and before the broker.
	if eerr := endSessions(); eerr != nil {
		fmt.Fprintf(c.stderr, "agentbus setup: the broker still lists this machine's sessions, as it couldn't be told they are gone: %v\n", eerr)
	}
	if uerr := uninstallService("broker"); uerr != nil {
		err = errors.Join(err, uerr)
	}
	if lerr := standalone.Leave(); lerr != nil {
		err = errors.Join(err, lerr)
	}
	dir, db, keys, kerr := standalone.KeptBroker()
	if kerr != nil {
		err = errors.Join(err, kerr)
	} else if !db {
		if path, perr := brokerChoicesPath(); perr != nil {
			err = errors.Join(err, perr)
		} else if rerr := os.Remove(path); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			err = errors.Join(err, rerr)
		}
	}
	out := c.stdout
	if c.json {
		out = c.stderr // standard output is the steps, kept parseable
		if perr := c.printJSON(nonNil(steps)); perr != nil {
			return c.refuse("setup", perr)
		}
	} else {
		c.printSteps(steps, true, "", "")
		fmt.Fprintln(c.stdout, "Stopped and removed the daemon and broker services, if they were installed, and left the broker.")
	}
	var kept string
	switch {
	case db && keys:
		kept = "messages and secret"
	case db:
		kept = "messages"
	case keys:
		kept = "secret"
	}
	if kept != "" {
		fmt.Fprintf(out, "Kept the broker's %s in %s; `agentbus setup broker` uses them again.\n", kept, dir)
	}
	if err != nil {
		return c.refuse("setup", err)
	}
	return exitOK
}

// endSessions tells the broker this machine has joined, if any, that its sessions are gone. The
// broker marks a host's sessions gone only when the host reports, and this one won't again.
func endSessions() error {
	cfg, err := standalone.LoadDaemon()
	if errors.Is(err, standalone.ErrNotJoined) {
		return nil
	}
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), joinCheckWait)
	defer cancel()
	return client.NewBroker(standalone.Client(cfg.Cert), cfg.URL, cfg.Token).Sync(ctx, cfg.Host, nil)
}

// ask asks a person whether this machine is the broker or a workstation, and for a workstation
// the token.
func (c *cli) ask() (role, token string, err error) {
	for {
		a, err := c.prompt("Is this machine the broker, which holds every message (one machine every workstation can reach), or a workstation that joins it? [broker/workstation]: ")
		if err != nil {
			return "", "", err
		}
		switch strings.ToLower(a) {
		case "b", "broker":
			return "broker", "", nil
		case "w", "workstation":
			return "workstation", "", nil
		}
	}
}

func (c *cli) prompt(q string) (string, error) {
	fmt.Fprint(c.stderr, q) // standard output is setup's answer, which --json keeps parseable
	if c.lines == nil {
		c.lines = bufio.NewScanner(c.stdin)
	}
	if !c.lines.Scan() {
		if err := c.lines.Err(); err != nil {
			return "", err
		}
		return "", io.ErrUnexpectedEOF
	}
	return strings.TrimSpace(c.lines.Text()), nil
}

// ensure leaves command's service alone when it is the one this binary would install with flags
// and it serves, and otherwise installs, or replaces, it and waits for it to serve. restart
// replaces it whatever.
func (c *cli) ensure(command string, flags []string, restart bool, serves func(context.Context) bool) (string, error) {
	if serviceCurrent(command, flags) && !restart && probe(serves) {
		return already, nil
	}
	existed := serviceInstalled(command)
	if _, err := installService(command, flags); err != nil {
		return "", err
	}
	deadline := time.Now().Add(startWait)
	for !probe(serves) {
		if time.Now().After(deadline) {
			return "", fmt.Errorf("started %s, but it didn't answer within %s: %s", standalone.ServiceName(command), startWait, logHint(command))
		}
		time.Sleep(250 * time.Millisecond)
	}
	if existed {
		return restarted, nil
	}
	return started, nil
}

func probe(serves func(context.Context) bool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return serves(ctx)
}

func logHint(command string) string {
	if p, err := standalone.LogPath(command); err == nil && runtime.GOOS == "windows" {
		return "see " + p
	}
	return "see journalctl --user -u " + standalone.ServiceName(command)
}

// daemonServes reports whether a daemon answers on this host's local endpoint as host.
func daemonServes(ctx context.Context, host string) bool {
	hc, base, err := connect()
	if err != nil {
		return false
	}
	cfg, err := client.New(hc, base).Config(ctx)
	return err == nil && cfg.Host == host
}

func daemonServesAny(ctx context.Context) bool {
	hc, base, err := connect()
	if err != nil {
		return false
	}
	_, err = client.New(hc, base).Config(ctx)
	return err == nil
}

// daemonReachesBroker checks that the daemon reaches the broker at url, which it joined.
func daemonReachesBroker(url string) error {
	hc, base, err := connect()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), endpoint.RequestTimeout)
	defer cancel()
	cl := client.New(hc, base)
	cfg, err := cl.Config(ctx)
	if err != nil {
		return fmt.Errorf("the daemon didn't answer: %w", err)
	}
	if m := protocolMismatch(cfg.Protocol); m != "" {
		return errors.New(m)
	}
	if _, err := cl.Sessions(ctx); err != nil {
		return errors.New(brokerProblem(err, cfg.Protocol, url))
	}
	return nil
}
