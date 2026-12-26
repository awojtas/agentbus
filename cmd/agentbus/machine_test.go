package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/internal/setup"
	"github.com/awojtas/agentbus/v3/internal/standalone"
	"github.com/awojtas/agentbus/v3/wire"
)

// fakeServices stands in for the service manager: installing the broker serves it on ln, and
// installing the daemon (re)starts it in-process, as the real services would.
type fakeServices struct {
	t         *testing.T
	ln        net.Listener
	installed map[string]string // command to the flags it was installed with
	installs  []string
	stops     []func()
	running   map[string]func() // command to what stops it
}

func newFakeServices(t *testing.T, ln net.Listener) *fakeServices {
	f := &fakeServices{t: t, ln: ln, installed: map[string]string{}, running: map[string]func(){}}
	oldI, oldU, oldC, oldN := installService, uninstallService, serviceCurrent, serviceInstalled
	oldS, oldH, oldL := setupHarnesses, undoHarnesses, stopsAtLogout
	stopsAtLogout = func() (string, bool) { return "", false }
	installService, uninstallService, serviceCurrent = f.install, f.uninstall, f.current
	serviceInstalled = func(command string) bool { _, ok := f.installed[command]; return ok }
	setupHarnesses = func() ([]setup.Step, error) {
		return []setup.Step{{Harness: "Claude Code", Item: "hooks", Result: setup.Unchanged}}, nil
	}
	undoHarnesses = func() ([]setup.Step, error) { return nil, nil }
	t.Cleanup(func() {
		installService, uninstallService, serviceCurrent, serviceInstalled = oldI, oldU, oldC, oldN
		setupHarnesses, undoHarnesses, stopsAtLogout = oldS, oldH, oldL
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
	if stop := f.running[command]; stop != nil {
		stop()
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	// A service is stopped when it restarts and again at cleanup.
	stop := sync.OnceFunc(func() { cancel(); <-done })
	switch command {
	case "broker":
		ln := f.ln
		f.ln = nil
		if ln == nil { // installed before: serve on the same port again
			var err error
			if ln, err = net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", brokerPort)); err != nil {
				cancel()
				return "", err
			}
		}
		go func() { done <- standalone.ServeBroker(ctx, ln, log, broker.DefaultRetention) }()
	case "daemon":
		go func() { done <- standalone.RunDaemon(ctx, log) }()
	}
	f.running[command] = stop
	f.stops = append(f.stops, stop)
	return standalone.ServiceName(command), nil
}

func (f *fakeServices) uninstall(command string) error {
	if stop := f.running[command]; stop != nil {
		stop()
	}
	delete(f.running, command)
	delete(f.installed, command)
	return nil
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
	if rr := runCLI("", nil, "setup", "workstation", "--host", "ws9", bad.String()); rr.code != exitRefused || !strings.Contains(rr.stderr, "current token") {
		t.Errorf("setup workstation with a wrong secret: exit %d, %q", rr.code, rr.stderr)
	}
	if cfg, _ := standalone.LoadDaemon(); cfg.Host != "ws2" {
		t.Errorf("a refused join changed the saved join: %+v", cfg)
	}
}

// Setup ends by naming the services here that stop at logout, when they do.
func TestSetupWarnsOfLogout(t *testing.T) {
	const fix = "sudo loginctl enable-linger alice"
	f := machineHome(t)
	check := func(name, want string, args ...string) {
		t.Helper()
		r := runCLI("", nil, append([]string{"setup"}, args...)...)
		lines := strings.Split(strings.TrimSpace(r.stdout), "\n")
		last := lines[len(lines)-1]
		if r.code != exitOK || strings.Contains(r.stdout, "enable-linger") != (want != "") ||
			want != "" && (!strings.HasPrefix(last, "Warning: "+want) || !strings.HasSuffix(last, fix)) {
			t.Errorf("%s: setup = %d %q %q; want its last line to warn %q", name, r.code, r.stdout, r.stderr, want)
		}
		if rep := setupJSON(t, "", args...); !strings.HasPrefix(rep.Logout, want) || (rep.Logout == "") != (want == "") {
			t.Errorf("%s: setup --json's logout = %q, want %q", name, rep.Logout, want)
		}
	}

	check("lingering", "", "broker", "--host", "ws1")
	stopsAtLogout = func() (string, bool) { return "alice", true }
	check("broker", "the broker and daemon on this machine stop ")
	delete(f.installed, "broker") // it still serves, as one on another machine does
	check("workstation", "the daemon on this machine stops ", "workstation")
}

// Where a host runs the daemon, its services aren't setup's to warn about.
func TestSetupUnderHostSaysNothingOfLogout(t *testing.T) {
	startHookDaemon(t)
	conf := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", conf)
	t.Setenv("APPDATA", conf)
	newFakeServices(t, nil)
	stopsAtLogout = func() (string, bool) { return "alice", true }
	if r := runCLI("", nil, "setup"); r.code != exitOK || strings.Contains(r.stdout+r.stderr, "enable-linger") {
		t.Errorf("setup = %d %q %q; want no word of logout", r.code, r.stdout, r.stderr)
	}
	if rep := setupJSON(t, ""); rep.Logout != "" {
		t.Errorf("setup --json's logout = %q, want none", rep.Logout)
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

// An undo keeps the broker's history, so it keeps the retention and URL that go with it: the default
// retention would prune that history as soon as the broker is set up again.
func TestSetupUndoKeepsBrokerChoices(t *testing.T) {
	f := machineHome(t)
	pub := fmt.Sprintf("https://localhost:%d", brokerPort)
	token := setupJSON(t, "", "broker", "--keep", "365d", "--url", pub, "--host", "ws1").Token

	dir := brokerFolder(t)
	r := runCLI("", nil, "setup", "--undo")
	if r.code != exitOK || !strings.Contains(r.stdout, dir) || len(f.installed) != 0 {
		t.Fatalf("setup --undo = %d %q %q, leaving %q; want it to name %s", r.code, r.stdout, r.stderr, f.installed, dir)
	}
	r = runCLI("", nil, "setup", "--undo", "--json")
	var steps []setup.Step
	if err := json.Unmarshal([]byte(r.stdout), &steps); r.code != exitOK || err != nil || !strings.Contains(r.stderr, dir) {
		t.Fatalf("setup --undo --json = %d %q %q: %v; want it to name %s on standard error", r.code, r.stdout, r.stderr, err, dir)
	}

	rep := setupJSON(t, "", "broker", "--host", "ws1")
	if f.installed["broker"] != "--keep 365d" {
		t.Errorf("setup broker after an undo installed the broker with %q", f.installed["broker"])
	}
	if j, err := standalone.ParseJoin(rep.Token); err != nil || j.URL != pub || rep.Token != token {
		t.Errorf("setup broker after an undo gave the token %+v: %v", j, err)
	}
}

// An undo ends the machine's sessions at the broker: nothing else ever would, and a session left
// live there makes its title ambiguous wherever the broker, or a restored copy of it, runs on.
func TestSetupUndoEndsItsSessions(t *testing.T) {
	machineHome(t)
	j, err := standalone.ParseJoin(setupJSON(t, "", "broker", "--url", fmt.Sprintf("https://127.0.0.1:%d", brokerPort), "--host", "ws1").Token)
	if err != nil {
		t.Fatal(err)
	}
	cl := client.NewBroker(standalone.Client(j.Cert), j.URL, j.Token)
	for _, host := range []string{"ws1", "ws2"} {
		r := wire.Report{ID: host + "-id", Title: "alice", Harness: wire.HarnessOther, Status: wire.StatusIdle}
		if err := cl.Sync(t.Context(), host, []wire.Report{r}); err != nil {
			t.Fatal(err)
		}
	}
	if r := runCLI("", nil, "setup", "--undo"); r.code != exitOK || r.stderr != "" {
		t.Fatalf("setup --undo = %d %q", r.code, r.stderr)
	}

	setupJSON(t, "", "broker", "--host", "ws3")
	sessions, err := cl.Sessions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]wire.SessionStatus{}
	for _, s := range sessions {
		got[s.Host] = s.Status
	}
	if got["ws1"] != wire.StatusGone || got["ws2"] != wire.StatusIdle {
		t.Errorf("after ws1's undo the sessions are %v, want ws1's gone and ws2's idle", got)
	}

	// With the broker out of reach the undo still finishes, saying what it left.
	if err := uninstallService("broker"); err != nil {
		t.Fatal(err)
	}
	if r := runCLI("", nil, "setup", "--undo"); r.code != exitOK || !strings.Contains(r.stderr, "still lists") {
		t.Errorf("setup --undo without its broker = %d %q", r.code, r.stderr)
	}
}

// With no history left to protect, an undo forgets the broker's flags, and has no folder to name.
func TestSetupUndoWithoutHistory(t *testing.T) {
	machineHome(t)
	setupJSON(t, "", "broker", "--keep", "365d", "--host", "ws1")
	if r := runCLI("", nil, "setup", "--undo"); r.code != exitOK {
		t.Fatalf("setup --undo = %d %q", r.code, r.stderr)
	}
	dir := brokerFolder(t)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if r := runCLI("", nil, "setup", "--undo"); r.code != exitOK || strings.Contains(r.stdout, dir) {
		t.Fatalf("setup --undo with no broker folder = %d %q %q", r.code, r.stdout, r.stderr)
	}
	if b, err := loadBrokerChoices(); err != nil || b != (brokerChoices{}) {
		t.Errorf("setup --undo with no history kept %+v, %v", b, err)
	}
}

// The README's way to change the secret: delete keys.pem and run setup broker, with no undo.
func TestSetupBrokerChangesSecret(t *testing.T) {
	f := machineHome(t)
	pub := fmt.Sprintf("https://127.0.0.1:%d", brokerPort)
	old, err := standalone.ParseJoin(setupJSON(t, "", "broker", "--keep", "365d", "--url", pub, "--host", "ws1").Token)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(brokerFolder(t), "keys.pem")); err != nil {
		t.Fatal(err)
	}

	r := setupJSON(t, "", "broker")
	if r.Broker != restarted || r.Joined != joinedNow || r.Daemon != restarted || f.installed["broker"] != "--keep 365d" {
		t.Fatalf("setup broker without keys.pem: %+v, the broker with %q", r, f.installed["broker"])
	}
	now, err := standalone.ParseJoin(r.Token)
	if err != nil || now.Token == old.Token || now.Cert == old.Cert || now.URL != pub {
		t.Fatalf("setup broker without keys.pem gave the token %+v, was %+v: %v", now, old, err)
	}
	if err := standalone.Check(t.Context(), now); err != nil {
		t.Errorf("the broker refused its new token: %v", err)
	}
	old.Cert = now.Cert // so the secret is what is refused, not the pinned certificate
	if err := standalone.Check(t.Context(), old); err == nil {
		t.Error("the broker still takes the old secret")
	}
}

func brokerFolder(t *testing.T) string {
	t.Helper()
	dir, err := standalone.Dir()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "broker")
}
