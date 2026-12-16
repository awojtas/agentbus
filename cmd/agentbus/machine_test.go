package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/awojtas/agentbus/v2/broker"
	"github.com/awojtas/agentbus/v2/internal/setup"
	"github.com/awojtas/agentbus/v2/internal/standalone"
)

// fakeServices stands in for the service manager: installing the broker serves it on ln, and
// installing the daemon (re)starts it in-process, as the real services would.
type fakeServices struct {
	t         *testing.T
	ln        net.Listener
	installed map[string]string // command to the flags it was installed with
	installs  []string
	stops     []func()
	daemon    func() // stops the running daemon
}

func newFakeServices(t *testing.T, ln net.Listener) *fakeServices {
	f := &fakeServices{t: t, ln: ln, installed: map[string]string{}}
	oldI, oldC, oldN, oldS := installService, serviceCurrent, serviceInstalled, setupHarnesses
	installService, serviceCurrent = f.install, f.current
	serviceInstalled = func(command string) bool { _, ok := f.installed[command]; return ok }
	setupHarnesses = func() ([]setup.Step, error) {
		return []setup.Step{{Harness: "Claude Code", Item: "hooks", Result: setup.Unchanged}}, nil
	}
	t.Cleanup(func() {
		installService, serviceCurrent, serviceInstalled, setupHarnesses = oldI, oldC, oldN, oldS
		for _, stop := range slices.Backward(f.stops) {
			stop()
		}
	})
	return f
}

func (f *fakeServices) current(command string, flags []string) bool {
	have, ok := f.installed[command]
	return ok && have == strings.Join(flags, " ")
}

func (f *fakeServices) install(command string, flags []string) (string, error) {
	f.installs = append(f.installs, command)
	f.installed[command] = strings.Join(flags, " ")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	// The daemon is stopped when it restarts and again at cleanup.
	stop := sync.OnceFunc(func() { cancel(); <-done })
	switch command {
	case "broker":
		if f.ln == nil { // reinstalled: the broker already serving stands in for the restarted one
			cancel()
			return standalone.ServiceName(command), nil
		}
		ln := f.ln
		f.ln = nil
		go func() { done <- standalone.ServeBroker(ctx, ln, log, broker.DefaultRetention) }()
	case "daemon":
		if f.daemon != nil {
			f.daemon()
		}
		go func() { done <- standalone.RunDaemon(ctx, log) }()
		f.daemon = stop
	}
	f.stops = append(f.stops, stop)
	return standalone.ServiceName(command), nil
}

func setupJSON(t *testing.T, stdin string, args ...string) setupReport {
	t.Helper()
	r := runCLI(stdin, nil, append([]string{"setup", "--json"}, args...)...)
	if r.code != exitOK {
		t.Fatalf("setup %q: exit %d, %s", args, r.code, r.stderr)
	}
	var rep setupReport
	if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil {
		t.Fatalf("setup %q: %v: %s", args, err, r.stdout)
	}
	return rep
}

// machineHome isolates setup's configuration and the daemon's endpoint, and serves a broker on
// loopback for the fake broker service.
func machineHome(t *testing.T) *fakeServices {
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("APPDATA", home)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("LOCALAPPDATA", t.TempDir())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	old := brokerPort
	brokerPort = ln.Addr().(*net.TCPAddr).Port
	t.Cleanup(func() { brokerPort = old })
	return newFakeServices(t, ln)
}

func TestSetupBrokerAndWorkstation(t *testing.T) {
	f := machineHome(t)
	pub := fmt.Sprintf("https://127.0.0.1:%d", brokerPort)

	r := setupJSON(t, "", "broker", "--url", pub, "--host", "ws1", "--keep", "30d")
	if r.Role != "broker" || r.Broker != started || r.Joined != joinedNow || r.Daemon != started || r.Host != "ws1" {
		t.Fatalf("first setup broker: %+v", r)
	}
	token := r.Token
	if j, err := standalone.ParseJoin(token); err != nil || j.URL != pub {
		t.Fatalf("setup broker's token %+v: %v", j, err)
	}
	if !slices.Equal(f.installs, []string{"broker", "daemon"}) || f.installed["broker"] != "--keep 30d" {
		t.Fatalf("first setup broker installed %q, the broker with %q", f.installs, f.installed["broker"])
	}

	// Run again, by either form, nothing changes and nothing restarts; the token is printed again.
	f.installs = nil
	// --url and --keep stand until they are given again.
	for _, args := range [][]string{{"broker"}, nil} {
		r = setupJSON(t, "", args...)
		if r.Role != "broker" || r.Broker != already || r.Joined != already || r.Daemon != already || r.Token != token || len(f.installs) != 0 {
			t.Fatalf("setup %q again changed things: %+v, installed %q", args, r, f.installs)
		}
	}

	if r = setupJSON(t, "", "broker", "--keep", "0"); r.Broker != restarted || f.installed["broker"] != "--keep 0d" {
		t.Fatalf("setup broker with a new --keep: %+v, the broker with %q", r, f.installed["broker"])
	}

	// Joining with the token as another name restarts the daemon to take it.
	f.installs = nil
	r = setupJSON(t, "", "workstation", "--host", "ws2", token)
	if r.Role != "workstation" || r.Joined != joinedNow || r.Daemon != restarted || r.Host != "ws2" || !slices.Equal(f.installs, []string{"daemon"}) {
		t.Fatalf("setup workstation as a new host: %+v, installed %q", r, f.installs)
	}
	if cfg, err := standalone.LoadDaemon(); err != nil || cfg.Host != "ws2" {
		t.Fatalf("saved %+v, %v", cfg, err)
	}
	if rr := runCLI("", nil, "setup", "workstation", "not-a-token"); rr.code != exitRefused {
		t.Errorf("setup workstation with garbage: exit %d, %q", rr.code, rr.stderr)
	}
	bad, _ := standalone.ParseJoin(token)
	bad.Token = strings.Repeat("00", 32)
	if rr := runCLI("", nil, "setup", "workstation", "--host", "ws9", bad.String()); rr.code != exitRefused || !strings.Contains(rr.stderr, "didn't take the token") {
		t.Errorf("setup workstation with a wrong secret: exit %d, %q", rr.code, rr.stderr)
	}
	if cfg, _ := standalone.LoadDaemon(); cfg.Host != "ws2" {
		t.Errorf("a refused join changed the saved join: %+v", cfg)
	}
}

// At a terminal, setup asks what the machine is, and a workstation's token.
func TestSetupAsks(t *testing.T) {
	f := machineHome(t)
	old := isTerminal
	isTerminal = func(io.Reader) bool { return true }
	t.Cleanup(func() { isTerminal = old })

	// The broker's keys, and so its token, exist before it does.
	j, err := standalone.BrokerJoin(fmt.Sprintf("https://127.0.0.1:%d", brokerPort))
	if err != nil {
		t.Fatal(err)
	}
	f.install("broker", nil)
	f.installs = nil

	r := setupJSON(t, "huh\nw\n"+j.String()+"\n", "--host", "ws3")
	if r.Role != "workstation" || r.Joined != joinedNow || r.Daemon != started || r.Host != "ws3" || !slices.Equal(f.installs, []string{"daemon"}) {
		t.Fatalf("setup answering workstation: %+v, installed %q", r, f.installs)
	}
}
