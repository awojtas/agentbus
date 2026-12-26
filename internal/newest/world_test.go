//go:build linux

// Package newest tests agentbus against a real harness, the newest one npm has, run without signing
// in against a stub model on localhost. The Newest harnesses workflow runs it (docs/releasing.md).
// Linux only: a harness's TUI needs a terminal, which tmux gives it.
package newest

import (
	"bytes"
	"context"
	"crypto/rand"
	"log/slog"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/daemon"
	"github.com/awojtas/agentbus/v3/internal/standalone"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

const (
	// senderVar identifies the session the tests send from.
	senderVar = "AGENTBUS_NEWEST_SENDER"
	// exited is what a harness's terminal says once the harness has gone.
	exited = "exited with status"
	// wait bounds a step that should take a few seconds, on a slow runner.
	wait = time.Minute
)

// world is a workstation to run a harness on: its own home, broker and daemon, and a stub model.
type world struct {
	// t is the whole test's, which a harness started in one subtest runs on for.
	t                                            *testing.T
	home, codexHome, claudeDir, project, runtime string
	model                                        *stubModel
	cl                                           *client.Client
}

func newWorld(t *testing.T) *world {
	t.Helper()
	home := tempDir(t)
	w := &world{t: t, home: home, codexHome: filepath.Join(home, ".codex"), claudeDir: filepath.Join(home, ".claude"), project: filepath.Join(home, "project"), runtime: tempDir(t)}
	bin := filepath.Join(home, "bin")
	for _, d := range []string{w.codexHome, w.project, bin} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.Command("go", "build", "-o", filepath.Join(bin, "agentbus"), "../../cmd/agentbus").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	// Setup and the daemon run in this process, and find the harness and its files as these say.
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("XDG_RUNTIME_DIR", w.runtime)
	t.Setenv("CODEX_HOME", w.codexHome)
	t.Setenv("CLAUDE_CONFIG_DIR", w.claudeDir)

	w.model = startStubModel(t)
	w.startDaemon(t)
	if _, err := w.cl.Register(t.Context(), wire.Registration{ID: "sender", Title: "sender", Harness: wire.HarnessOther}); err != nil {
		t.Fatal(err)
	}
	return w
}

// startDaemon runs a broker and this host's daemon.
func (w *world) startDaemon(t *testing.T) {
	t.Helper()
	store, err := broker.Open(filepath.Join(w.home, "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	bus := httptest.NewServer(broker.NewServer(store).Handler())
	t.Cleanup(bus.Close)

	log := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- daemon.Run(ctx, daemon.Config{
			Host:         "h1",
			IdentityVars: append(slices.Clone(standalone.IdentityVars), senderVar),
			Broker:       client.NewBroker(bus.Client(), bus.URL, ""),
			Log:          slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug})),
		})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
		if t.Failed() {
			t.Logf("daemon log:\n%s", log)
		}
	})
	dir, err := local.Dir()
	if err != nil {
		t.Fatal(err)
	}
	w.waitFor(t, wait, "the daemon to listen", func() bool {
		hc, base, err := local.Client(dir)
		if err == nil {
			w.cl = client.New(hc, base)
		}
		return err == nil
	})
}

// send sends text from the sender's session. A send answers once the message has an outcome or the
// broker stops waiting for one, so its answer comes on the channel.
func (w *world) send(t *testing.T, to, text string) <-chan wire.Message {
	t.Helper()
	got := make(chan wire.Message, 1)
	go func() {
		m, err := w.cl.Send(context.Background(), wire.SendRequest{
			ID: rand.Text(), From: wire.Identity{senderVar: "sender"}, To: to, Kind: wire.KindMessage, Text: text,
		})
		if err != nil {
			t.Errorf("send to %s: %v", to, err)
		}
		got <- m
	}()
	return got
}

// withdrawn takes a sent message back, and fails unless it was in time.
func (w *world) withdrawn(t *testing.T, id string) {
	t.Helper()
	m, err := w.cl.Withdraw(t.Context(), wire.WithdrawRequest{ID: id, From: wire.Identity{senderVar: "sender"}})
	if err != nil || m.State != wire.StateWithdrawn {
		t.Fatalf("withdrawing it answered %+v, %v, want withdrawn", m, err)
	}
}

// settled waits for a sent message's outcome.
func (w *world) settled(t *testing.T, m wire.Message) wire.Message {
	t.Helper()
	return w.after(t, wire.StateQueued, m)
}

// after waits for a sent message to leave a state.
func (w *world) after(t *testing.T, state wire.State, m wire.Message) wire.Message {
	t.Helper()
	if m.ID == "" {
		t.FailNow() // send has said why
	}
	w.waitFor(t, wait, "the message to be more than "+string(state), func() bool {
		if m.State != state {
			return true
		}
		view, _, err := w.cl.Thread(t.Context(), m.Thread, 0, "")
		if err != nil {
			return false
		}
		if i := slices.IndexFunc(view.Messages, func(x wire.Message) bool { return x.ID == m.ID }); i >= 0 {
			m = view.Messages[i]
		}
		return m.State != state
	})
	return m
}

func (w *world) waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(d); !ok(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for %s", d, what)
		}
	}
}

// tui is a harness running in a terminal of its own.
type tui struct{ socket string }

// startTUI runs a harness in the project's folder, under its own tmux server. Its environment is
// only what is named here, so nothing of the session running the tests reaches it.
func (w *world) startTUI(t *testing.T, env []string, args ...string) *tui {
	t.Helper()
	ui := &tui{socket: filepath.Join(w.runtime, rand.Text()[:8])}
	// The shell stays when the harness exits, so what it printed can still be read.
	argv := append([]string{"-f", "/dev/null", "new-session", "-d", "-x", "150", "-y", "50", "-c", w.project,
		"sh", "-c", `"$@"; echo "` + exited + ` $?"; exec sleep 600`, "sh"}, args...)
	cmd := ui.tmux(argv...)
	cmd.Env = append([]string{"TERM=xterm-256color", "LANG=C.UTF-8", "SHELL=/bin/sh"}, env...)
	for _, k := range []string{"PATH", "HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "CODEX_HOME", "CLAUDE_CONFIG_DIR"} {
		cmd.Env = append(cmd.Env, k+"="+os.Getenv(k))
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("tmux: %v\n%s", err, out)
	}
	w.t.Cleanup(func() {
		if w.t.Failed() {
			w.t.Logf("%s's screen:\n%s", args[0], ui.screen())
		}
		ui.kill()
	})
	return ui
}

func (u *tui) tmux(args ...string) *exec.Cmd {
	return exec.Command("tmux", append([]string{"-S", u.socket}, args...)...)
}

// screen is what the terminal shows, less its blank lines.
func (u *tui) screen() string {
	out, _ := u.tmux("capture-pane", "-p").CombinedOutput()
	lines := slices.DeleteFunc(strings.Split(string(out), "\n"), func(l string) bool { return strings.TrimSpace(l) == "" })
	return strings.Join(lines, "\n")
}

// press types keys, as tmux names them.
func (u *tui) press(t *testing.T, keys ...string) {
	t.Helper()
	if out, err := u.tmux(append([]string{"send-keys"}, keys...)...).CombinedOutput(); err != nil {
		t.Fatalf("tmux send-keys: %v\n%s", err, out)
	}
}

// kill closes the terminal, as closing its window does.
func (u *tui) kill() { u.tmux("kill-server").Run() }

func writeFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

// tempDir is short, for the sockets in it, and unlike t.TempDir doesn't fail the test when a harness
// that is still exiting writes to it as it is removed.
func tempDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("", "ab")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func count(texts []string, s string) int {
	n := 0
	for _, t := range texts {
		n += strings.Count(t, s)
	}
	return n
}

// syncBuffer is a bytes.Buffer a process or the daemon can write while the test reads it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
