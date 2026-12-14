package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/awojtas/agentbus/v2/client"
	"github.com/awojtas/agentbus/v2/instructions"
	"github.com/awojtas/agentbus/v2/wire"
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

// Codex's hooks register the thread from what Codex passes on standard input, since a hook runs
// in Codex's shared app-server, whose environment and process belong to no one session. So the
// group and roles in that environment aren't the session's, and its end unregisters it.
func TestHookCodex(t *testing.T) {
	d := startHookDaemon(t)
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

	r := runCLI("", nil, "setup")
	if r.code != 0 || !strings.Contains(r.stdout, "Codex hooks") || !strings.Contains(r.stdout, "added") ||
		!strings.Contains(r.stdout, "Trust all and continue") || !strings.Contains(r.stdout, "agentbus daemon join") {
		t.Fatalf("setup = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r = runCLI("", nil, "setup", "--json")
	var steps []struct{ Harness, Item, Result string }
	if r.code != 0 || json.Unmarshal([]byte(r.stdout), &steps) != nil || len(steps) != 3 || steps[0].Result != "unchanged" {
		t.Fatalf("setup --json = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r = runCLI("", nil, "setup", "--undo")
	if r.code != 0 || !strings.Contains(r.stdout, "removed") {
		t.Fatalf("setup --undo = %d %q %q", r.code, r.stdout, r.stderr)
	}
	if r := runCLI("", nil, "setup", "extra"); r.code != exitUsage {
		t.Errorf("setup extra: exit %d", r.code)
	}
}
