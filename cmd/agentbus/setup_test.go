package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/instructions"
	"github.com/awojtas/agentbus/v3/internal/setup"
	"github.com/awojtas/agentbus/v3/wire"
)

// hookDaemon is the fake daemon, plus the unregistrations it was sent.
type hookDaemon struct {
	*fakeDaemon
	mu    sync.Mutex
	unreg []string
}

func startHookDaemon(t *testing.T) *hookDaemon {
	t.Helper()
	d := &hookDaemon{fakeDaemon: &fakeDaemon{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/unregister" {
			d.fakeDaemon.ServeHTTP(w, r)
			return
		}
		var req struct{ ID string }
		_ = json.NewDecoder(r.Body).Decode(&req)
		d.mu.Lock()
		d.unreg = append(d.unreg, req.ID)
		d.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	return d
}

func hookStdin(event, session, cwd, rollout string) string {
	b, _ := json.Marshal(map[string]string{"hook_event_name": event, "session_id": session, "cwd": cwd,
		"transcript_path": rollout, "source": "startup"})
	return string(b)
}

// Claude Code's SessionStart hook registers the session, in the group and with the roles its
// environment gives, and hands the agent its instructions.
func TestHookClaude(t *testing.T) {
	d := startHookDaemon(t)
	old := getppid
	getppid = func() int { return 4242 }
	t.Cleanup(func() { getppid = old })

	e := append(env, "AGENTBUS_GROUP=agentbus", "AGENTBUS_ROLES=engineer, ci-engineer,,")
	r := runCLI(hookStdin("SessionStart", "cc-session", filepath.Join("work", "alice"), "/t.jsonl"), e, "hook", "claude")
	if r.code != 0 || !strings.Contains(r.stdout, instructions.Agent) || !strings.Contains(r.stdout, "host1/alice") {
		t.Fatalf("hook claude = %d %q %q", r.code, r.stdout, r.stderr)
	}
	want := wire.Registration{ID: "spammy-1", Title: "alice", Group: "agentbus", Roles: []string{"engineer", "ci-engineer"},
		Harness: wire.HarnessClaude, Handle: wire.Handle{ClaudeSocket: "/tmp/cc.sock", ClaudeToken: "tok", PID: 4242}}
	if len(d.regs) != 1 || !reflect.DeepEqual(d.regs[0], want) {
		t.Fatalf("daemon got %+v, want %+v", d.regs, want)
	}

	// Another event does nothing.
	if r := runCLI(hookStdin("Stop", "cc-session", "/w", ""), e, "hook", "claude"); r.code != 0 || r.stdout != "" || len(d.regs) != 1 {
		t.Fatalf("hook claude Stop = %d %q; %d registrations", r.code, r.stdout, len(d.regs))
	}
}

// stubProcs makes the hook's parent getppid's answer and the process table procs.
func stubProcs(t *testing.T, ppid int, procs map[int]proc) {
	t.Helper()
	oldPPID, oldRead := getppid, readProc
	getppid = func() int { return ppid }
	readProc = func(pid int) (proc, error) {
		if p, ok := procs[pid]; ok {
			return p, nil
		}
		return proc{}, os.ErrNotExist
	}
	t.Cleanup(func() { getppid, readProc = oldPPID, oldRead })
}

// appServer is Codex's shared app-server, which runs every session's hooks in the environment of
// whichever session started it.
var appServer = proc{ppid: 1, name: "codex", args: []string{"codex", "app-server", "--listen", "unix://", "--managed-daemon"}}

// Codex's hooks register the thread from what Codex passes on standard input, and its end
// unregisters it. Run by the shared app-server, the hook's environment isn't the session's, so the
// group and roles in it aren't either.
func TestHookCodex(t *testing.T) {
	d := startHookDaemon(t)
	stubProcs(t, 300, map[int]proc{300: appServer})
	e := []string{"CODEX_THREAD_ID=someone-else", "AGENTBUS_GROUP=agentbus", "AGENTBUS_ROLES=engineer"}
	r := runCLI(hookStdin("SessionStart", "th-1", filepath.Join("work", "bob"), "/r/rollout-th-1.jsonl"), e, "hook", "codex")
	if r.code != 0 || !strings.Contains(r.stdout, instructions.Agent) {
		t.Fatalf("hook codex = %d %q %q", r.code, r.stdout, r.stderr)
	}
	want := wire.Registration{ID: "th-1", Title: "bob", Harness: wire.HarnessCodex,
		Handle: wire.Handle{CodexThread: "th-1", CodexRollout: "/r/rollout-th-1.jsonl"}}
	if len(d.regs) != 1 || !reflect.DeepEqual(d.regs[0], want) {
		t.Fatalf("daemon got %+v, want %+v", d.regs, want)
	}

	r = runCLI(hookStdin("SessionEnd", "th-1", "/w", ""), e, "hook", "codex")
	if r.code != 0 || r.stdout != "" || !reflect.DeepEqual(d.unreg, []string{"th-1"}) {
		t.Fatalf("hook codex SessionEnd = %d %q %q; unregistered %q", r.code, r.stdout, r.stderr, d.unreg)
	}

	r = runCLI(hookStdin("SessionStart", "", "/w", ""), e, "hook", "codex")
	if r.code != 0 || len(d.regs) != 1 || !strings.Contains(r.stderr, "session_id") {
		t.Fatalf("hook codex without a thread = %d %q", r.code, r.stderr)
	}
}

// A Codex TUI run embedded (codex --no-daemon) runs the hook as its own child, so the environment
// is the session's: each session gets its own group and roles, and registers the TUI so the
// session is gone when it exits, whether or not Codex sends SessionEnd. Sessions that share an
// app-server get none, not each other's.
func TestHookCodexRoles(t *testing.T) {
	for _, s := range []struct {
		thread, roles string
		tui           int
	}{{"th-a", "reviewer", 101}, {"th-b", "engineer", 102}} {
		d := startHookDaemon(t)
		stubProcs(t, s.tui, map[int]proc{s.tui: {ppid: 1, name: "codex", args: []string{"codex", "--no-daemon"}}})
		e := []string{"AGENTBUS_GROUP=agentbus", "AGENTBUS_ROLES=" + s.roles}
		if r := runCLI(hookStdin("SessionStart", s.thread, "/w/"+s.thread, "/r.jsonl"), e, "hook", "codex"); r.code != 0 {
			t.Fatalf("hook codex = %d %q", r.code, r.stderr)
		}
		want := wire.Registration{ID: s.thread, Title: s.thread, Group: "agentbus", Roles: []string{s.roles}, Harness: wire.HarnessCodex,
			Handle: wire.Handle{CodexThread: s.thread, CodexRollout: "/r.jsonl", PID: s.tui}}
		if len(d.regs) != 1 || !reflect.DeepEqual(d.regs[0], want) {
			t.Fatalf("daemon got %+v, want %+v", d.regs, want)
		}
	}

	// Two sessions under one app-server, which the first one started: neither gets a role.
	d := startHookDaemon(t)
	stubProcs(t, 300, map[int]proc{300: appServer})
	e := []string{"AGENTBUS_GROUP=agentbus", "AGENTBUS_ROLES=reviewer"}
	for _, th := range []string{"th-c", "th-d"} {
		if r := runCLI(hookStdin("SessionStart", th, "/w", "/r.jsonl"), e, "hook", "codex"); r.code != 0 {
			t.Fatalf("hook codex = %d %q", r.code, r.stderr)
		}
	}
	for _, r := range d.regs {
		if r.Group != "" || len(r.Roles) != 0 || r.Handle.PID != 0 {
			t.Fatalf("a session under the shared app-server got %+v", r)
		}
	}
	if len(d.regs) != 2 {
		t.Fatalf("%d registrations, want 2", len(d.regs))
	}

	// Embedded, with no group or roles set: none.
	d = startHookDaemon(t)
	stubProcs(t, 101, map[int]proc{101: {ppid: 1, name: "codex", args: []string{"codex", "--no-daemon"}}})
	if r := runCLI(hookStdin("SessionStart", "th-e", "/w", "/r.jsonl"), nil, "hook", "codex"); r.code != 0 {
		t.Fatalf("hook codex = %d %q", r.code, r.stderr)
	}
	if len(d.regs) != 1 || d.regs[0].Group != "" || len(d.regs[0].Roles) != 0 {
		t.Fatalf("daemon got %+v, want no group or roles", d.regs)
	}
}

// codexTUI finds the TUI only when the hook's Codex is one, through any shell, and never when it
// is an app-server or can't be read.
func TestCodexTUI(t *testing.T) {
	tui := proc{ppid: 1, name: "codex", args: []string{"codex", "--no-daemon"}}
	for _, c := range []struct {
		name  string
		procs map[int]proc
		want  int
	}{
		{"TUI", map[int]proc{10: tui}, 10},
		{"TUI on Windows", map[int]proc{10: {ppid: 1, name: "codex.exe", args: []string{`C:\bin\codex.exe`, "--no-daemon"}}}, 10},
		{"TUI from npm", map[int]proc{10: {ppid: 1, name: "codex-x86_64-unknown-linux-musl", args: []string{"codex"}}}, 10},
		{"TUI through a shell", map[int]proc{10: {ppid: 9, name: "sh"}, 9: tui}, 9},
		{"TUI through cmd", map[int]proc{10: {ppid: 9, name: "cmd.exe"}, 9: {ppid: 1, name: "codex.exe", args: []string{"codex"}}}, 9},
		{"TUI through npm's launcher", map[int]proc{10: {ppid: 9, name: "node", args: []string{"node", "/usr/lib/node_modules/@grainboxlimited/agentbus/bin/agentbus.js", "hook", "codex"}}, 9: tui}, 9},
		{"TUI through npm's launcher on Windows", map[int]proc{
			10: {ppid: 9, name: "node.exe", args: []string{"node.exe", `C:\npm\node_modules\@grainboxlimited\agentbus\bin\agentbus.js`, "hook", "codex"}},
			9:  {ppid: 8, name: "cmd.exe"},
			8:  {ppid: 1, name: "codex.exe", args: []string{"codex.exe", "--no-daemon"}}}, 8},
		{"app-server through npm's launcher", map[int]proc{10: {ppid: 9, name: "node", args: []string{"node", "/x/agentbus.js"}}, 9: appServer}, 0},
		{"another Node program", map[int]proc{10: {ppid: 9, name: "node", args: []string{"node", "/x/other.js"}}, 9: tui}, 0},
		{"app-server", map[int]proc{10: appServer}, 0},
		{"app-server through a shell", map[int]proc{10: {ppid: 9, name: "bash"}, 9: appServer}, 0},
		{"app-server started by a TUI", map[int]proc{10: {ppid: 9, name: "codex", args: appServer.args}, 9: tui}, 0},
		{"not Codex", map[int]proc{10: {ppid: 1, name: "bash"}, 1: {name: "systemd"}}, 0},
		{"unreadable", map[int]proc{}, 0},
		{"unreadable through a shell", map[int]proc{10: {ppid: 9, name: "sh"}}, 0},
		{"shells all the way", map[int]proc{10: {ppid: 9, name: "sh"}, 9: {ppid: 8, name: "sh"}, 8: {ppid: 7, name: "sh"}, 7: {ppid: 6, name: "sh"}, 6: {ppid: 5, name: "sh"}, 5: tui}, 0},
	} {
		read := func(pid int) (proc, error) {
			if p, ok := c.procs[pid]; ok {
				return p, nil
			}
			return proc{}, os.ErrNotExist
		}
		if got := codexTUI(10, read); got != c.want {
			t.Errorf("%s: codexTUI = %d, want %d", c.name, got, c.want)
		}
	}
}

// readProc reads a real process: this one.
func TestReadProc(t *testing.T) {
	p, err := readProc(os.Getpid())
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if p.ppid != os.Getppid() || p.name != filepath.Base(exe) || len(p.args) == 0 || p.args[len(p.args)-1] != os.Args[len(os.Args)-1] {
		t.Fatalf("readProc(self) = %+v; want ppid %d, name %q, args ending %q", p, os.Getppid(), filepath.Base(exe), os.Args[len(os.Args)-1])
	}
}

// A hook never fails the session's start: without the daemon, or given input it can't read, it
// says why on standard error and still hands the agent its instructions.
func TestHookWithoutDaemon(t *testing.T) {
	setConnect(t, func() (*http.Client, string, error) { return nil, "", client.ErrNotRunning })
	r := runCLI(hookStdin("SessionStart", "th-1", "/w", "/r.jsonl"), nil, "hook", "codex")
	if r.code != 0 || !strings.Contains(r.stdout, instructions.Agent) || !strings.Contains(r.stderr, client.ErrNotRunning.Error()) {
		t.Fatalf("hook without daemon = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r = runCLI("not json", nil, "hook", "claude")
	if r.code != 0 || r.stderr == "" {
		t.Fatalf("hook with bad input = %d %q", r.code, r.stderr)
	}
	for _, args := range [][]string{{"hook"}, {"hook", "opencode"}, {"hook", "claude", "extra"}} {
		if r := runCLI("{}", nil, args...); r.code != exitUsage {
			t.Errorf("%v: exit %d", args, r.code)
		}
	}
}

func TestSetupCommand(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "xdg"))
	t.Setenv("APPDATA", filepath.Join(dir, "xdg"))
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(dir, "claude"))
	t.Setenv("CODEX_HOME", filepath.Join(dir, "codex"))
	t.Setenv("PATH", "")
	if err := os.MkdirAll(filepath.Join(dir, "codex"), 0o755); err != nil {
		t.Fatal(err)
	}

	setConnect(t, func() (*http.Client, string, error) { return nil, "", client.ErrNotRunning })
	if r := runCLI("", nil, "setup"); r.code != exitUsage || !strings.Contains(r.stderr, "setup broker") {
		t.Fatalf("setup with no daemon, no join and no terminal = %d %q", r.code, r.stderr)
	}

	// Where a host runs the daemon, setup sets up only the harnesses.
	startHookDaemon(t)
	r := runCLI("", nil, "setup")
	if r.code != 0 || !strings.Contains(r.stdout, "Codex hooks") || !strings.Contains(r.stdout, "added") ||
		!strings.Contains(r.stdout, "Trust all and continue") || strings.Contains(r.stdout, "daemon:") {
		t.Fatalf("setup = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r = runCLI("", nil, "setup", "--json")
	var rep struct {
		Harnesses []struct{ Harness, Item, Result string }
	}
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &rep) != nil || len(rep.Harnesses) != 3 || rep.Harnesses[0].Result != "unchanged" {
		t.Fatalf("setup --json = %d %q %q", r.code, r.stdout, r.stderr)
	}
	var uninstalled []string
	old := uninstallService
	uninstallService = func(command string) error { uninstalled = append(uninstalled, command); return nil }
	t.Cleanup(func() { uninstallService = old })
	r = runCLI("", nil, "setup", "--undo")
	if r.code != 0 || !strings.Contains(r.stdout, "removed") {
		t.Fatalf("setup --undo = %d %q %q", r.code, r.stdout, r.stderr)
	}
	if !slices.Equal(uninstalled, []string{"daemon", "broker"}) {
		t.Errorf("setup --undo uninstalled %q", uninstalled)
	}
	for _, args := range [][]string{{"setup", "extra"}, {"setup", "broker", "x"}, {"setup", "workstation", "a", "b"},
		{"setup", "workstation", "--url", "https://x", "t"}, {"setup", "--undo", "broker"}} {
		if r := runCLI("", nil, args...); r.code != exitUsage {
			t.Errorf("%q: exit %d", args, r.code)
		}
	}
}

// The hooks run plain `agentbus`, so setup warns when this shell can't find it, and then doesn't
// promise that sessions register.
func TestSetupWarnsOffPath(t *testing.T) {
	const promise = "Sessions started from now on register themselves"
	startHookDaemon(t) // a host runs the daemon, so setup reaches only the harnesses
	oldS, oldH, oldU := setupHarnesses, undoHarnesses, uninstallService
	t.Cleanup(func() { setupHarnesses, undoHarnesses, uninstallService = oldS, oldH, oldU })
	uninstallService = func(string) error { return nil }
	harness := func(name string) {
		steps := func() ([]setup.Step, error) {
			return []setup.Step{{Harness: name, Item: "it", Result: setup.Unchanged}}, nil
		}
		setupHarnesses, undoHarnesses = steps, steps
	}
	conf := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", conf)
	t.Setenv("APPDATA", conf)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// bash reads only this one when it is there.
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.WriteFile(filepath.Join(home, ".bash_profile"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	add := `echo 'export PATH="` + filepath.Dir(exe) + `:$PATH"' >>~/.bash_profile`
	if runtime.GOOS == "windows" {
		add = `[Environment]::SetEnvironmentVariable('Path', "` + filepath.Dir(exe) + `;" + `
	}
	check := func(t *testing.T, warns bool) {
		t.Helper()
		r := runCLI("", nil, "setup")
		if r.code != exitOK || strings.Contains(r.stdout, promise) == warns ||
			strings.Contains(r.stdout, "Claude Code and Codex sessions may not register") != warns || strings.Contains(r.stdout, add) != warns {
			t.Errorf("setup = %d %q %q; want a warning: %v", r.code, r.stdout, r.stderr, warns)
		}
		r = runCLI("", nil, "setup", "--json")
		var rep map[string]any
		if err := json.Unmarshal([]byte(r.stdout), &rep); r.code != exitOK || err != nil {
			t.Fatalf("setup --json = %d %q %q: %v", r.code, r.stdout, r.stderr, err)
		}
		if w, there := rep["warning"].(string); there != warns || strings.Contains(w, add) != warns {
			t.Errorf("setup --json's warning = %q; want one: %v", w, warns)
		}
		if r = runCLI("", nil, "setup", "--undo"); r.code != exitOK || strings.Contains(r.stdout+r.stderr, "PATH") {
			t.Errorf("setup --undo = %d %q %q; want no warning", r.code, r.stdout, r.stderr)
		}
	}

	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for _, name := range []string{"Claude Code", "Codex"} {
		t.Run(name, func(t *testing.T) { harness(name); check(t, true) })
	}
	// OpenCode's plugin registers its sessions without running agentbus.
	t.Run("OpenCode", func(t *testing.T) { harness("OpenCode"); check(t, false) })

	shim := "agentbus" // npm's, which is never the binary it runs
	if runtime.GOOS == "windows" {
		shim = "agentbus.cmd"
	}
	if err := os.WriteFile(filepath.Join(bin, shim), nil, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Run("npm's shim on PATH", func(t *testing.T) { harness("Claude Code"); check(t, false) })
}

// Setup promises that sessions register only for the harnesses where they will.
func TestSetupWarnsOfAnOldOpenCode2(t *testing.T) {
	startHookDaemon(t) // a host runs the daemon, so setup reaches only the harnesses
	old := uninstallService
	t.Cleanup(func() { uninstallService = old })
	uninstallService = func(string) error { return nil }
	const promise = "essions started from now on register themselves"
	for _, tc := range []struct {
		name, out    string
		codex, warns bool
		says, not    string
	}{
		{"version 1", "1.19.6", true, false, "\nSessions started from now on register themselves; restart", "Warning"},
		{"version 2", "opencode v2.6.7", true, false, "\nSessions started from now on register themselves; restart", "Warning"},
		{"old version 2", "opencode v2.2.7", true, true, "\nCodex sessions started from now on register themselves; restart", "\nSessions started"},
		{"old version 2 alone", "opencode v2.2.7", false, true, "OpenCode plugin: added", promise},
		{"unreadable", "who knows", true, false, "\nSessions started from now on register themselves; restart", "Warning"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("HOME", dir)
			t.Setenv("USERPROFILE", dir)
			t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "xdg"))
			t.Setenv("APPDATA", filepath.Join(dir, "xdg"))
			t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(dir, "claude"))
			t.Setenv("CODEX_HOME", filepath.Join(dir, "codex"))
			fakeOpenCode(t, tc.out)
			if tc.codex {
				if err := os.MkdirAll(filepath.Join(dir, "codex"), 0o755); err != nil {
					t.Fatal(err)
				}
				// So that there is no warning about PATH.
				for _, shim := range []string{"agentbus", "agentbus.cmd"} {
					if err := os.WriteFile(filepath.Join(os.Getenv("PATH"), shim), nil, 0o755); err != nil {
						t.Fatal(err)
					}
				}
			}
			r := runCLI("", nil, "setup")
			if r.code != exitOK || !strings.Contains(r.stdout, tc.says) || strings.Contains(r.stdout, tc.not) ||
				strings.Contains(r.stdout, "2.3.0 or later") != tc.warns || strings.Contains(r.stdout, "Codex hooks: added") != tc.codex {
				t.Errorf("setup = %d %q %q", r.code, r.stdout, r.stderr)
			}
			r = runCLI("", nil, "setup", "--json")
			var rep struct{ OpenCodeWarning string }
			if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil || r.code != exitOK || strings.Contains(rep.OpenCodeWarning, "2.2.7") != tc.warns {
				t.Errorf("setup --json = %d %q: %v", r.code, r.stdout, err)
			}
			if r = runCLI("", nil, "setup", "--undo"); r.code != exitOK || strings.Contains(r.stdout+r.stderr, "2.3.0") {
				t.Errorf("setup --undo = %d %q %q; want no warning", r.code, r.stdout, r.stderr)
			}
		})
	}
}

// A launcher names a session with AGENTBUS_TITLE; empty or unset, the folder's name stays the title.
func TestHookTitle(t *testing.T) {
	old := getppid
	getppid = func() int { return 4242 }
	t.Cleanup(func() { getppid = old })
	for _, s := range []struct{ env, want string }{
		{"AGENTBUS_TITLE=session-manager-dev01", "session-manager-dev01"},
		{"AGENTBUS_TITLE=", "alice"},
		{"", "alice"},
	} {
		d := startHookDaemon(t)
		e := append([]string{s.env}, env...)
		if r := runCLI(hookStdin("SessionStart", "cc", filepath.Join("work", "alice"), ""), e, "hook", "claude"); r.code != 0 {
			t.Fatalf("hook claude = %d %q", r.code, r.stderr)
		}
		if len(d.regs) != 1 || d.regs[0].Title != s.want {
			t.Fatalf("%q: daemon got %+v, want title %q", s.env, d.regs, s.want)
		}
	}

	// Codex: only a TUI run embedded has its own environment, so only it takes the title; the
	// shared app-server's environment belongs to another session.
	e := []string{"AGENTBUS_TITLE=reviewer-1"}
	d := startHookDaemon(t)
	stubProcs(t, 101, map[int]proc{101: {ppid: 1, name: "codex", args: []string{"codex", "--no-daemon"}}})
	if r := runCLI(hookStdin("SessionStart", "th-a", "/w/bob", "/r.jsonl"), e, "hook", "codex"); r.code != 0 || len(d.regs) != 1 || d.regs[0].Title != "reviewer-1" {
		t.Fatalf("embedded codex = %d %q; daemon got %+v", r.code, r.stderr, d.regs)
	}
	d = startHookDaemon(t)
	stubProcs(t, 300, map[int]proc{300: appServer})
	if r := runCLI(hookStdin("SessionStart", "th-b", "/w/bob", "/r.jsonl"), e, "hook", "codex"); r.code != 0 || len(d.regs) != 1 || d.regs[0].Title != "bob" {
		t.Fatalf("shared app-server codex = %d %q; daemon got %+v", r.code, r.stderr, d.regs)
	}
	// With no cwd from Codex, the shared app-server's AGENTBUS_TITLE still isn't taken.
	d = startHookDaemon(t)
	if r := runCLI(hookStdin("SessionStart", "th-c", "", "/r.jsonl"), e, "hook", "codex"); r.code != 0 || len(d.regs) != 1 || d.regs[0].Title == "reviewer-1" {
		t.Fatalf("shared app-server codex without cwd = %d %q; daemon got %+v", r.code, r.stderr, d.regs)
	}
}
