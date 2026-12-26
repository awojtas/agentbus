//go:build linux

// Package newest tests agentbus against a real harness, the newest one npm has, run without signing
// in against a stub model on localhost. The Newest harnesses workflow runs it (docs/releasing.md).
// Linux only: a harness's TUI needs a terminal, which tmux gives it.
package newest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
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
	"github.com/awojtas/agentbus/v3/internal/setup"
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
	// rewriteWait bounds the wait for a queued message's first rewrite, a minute after it was sent.
	rewriteWait = 90 * time.Second
)

// TestCodex checks what agentbus relies on in the codex on PATH. The workflow reports a subtest that
// fails by its name, so each name says what no longer holds.
func TestCodex(t *testing.T) {
	if os.Getenv("AGENTBUS_NEWEST") != "codex" {
		t.Skip("AGENTBUS_NEWEST=codex runs this against the codex on PATH, which needs tmux too")
	}
	w := newWorld(t)
	writeFile(t, filepath.Join(w.codexHome, "config.toml"), fmt.Sprintf(`model = "stub"
model_provider = "stub"
check_for_update_on_startup = false

[model_providers.stub]
name = "stub"
base_url = "%s/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0

[projects.%q]
trust_level = "trusted"
`, w.model.URL, w.project))
	if _, err := setup.Install(); err != nil {
		t.Fatalf("agentbus setup: %v", err)
	}

	var busy wire.Session
	if !t.Run("codex --no-daemon starts and its hook has the session's own environment", func(t *testing.T) {
		busy, _ = w.startCodex(t, "busy")
	}) {
		return
	}

	t.Run("a message queued behind a running turn is rewritten then delivered once", func(t *testing.T) {
		t.Parallel()
		const text = "the first message"
		sent := w.send(t, busy.Title, text)
		w.waitFor(t, wait, "the message to be on the thread's queue", func() bool {
			return strings.Contains(w.queue(t, busy.ID), text)
		})
		w.waitFor(t, rewriteWait, "the queued message to be rewritten with its age", func() bool {
			return strings.Contains(w.queue(t, busy.ID), "(over 1m ago)")
		})
		w.model.release(busy.Title)
		if m := w.settled(t, <-sent); m.State != wire.StateDelivered {
			t.Fatalf("the message is %s (%s), want delivered", m.State, m.Reason)
		}

		// The next turn's request carries the whole conversation, so a repeat would show in it.
		const next = "the second message"
		if m := w.settled(t, <-w.send(t, busy.Title, next)); m.State != wire.StateDelivered {
			t.Fatalf("a second message is %s (%s), want delivered", m.State, m.Reason)
		}
		var got []string
		w.waitFor(t, wait, "a turn with both messages", func() bool {
			got = w.model.conversation(next)
			return got != nil
		})
		for _, want := range []string{text, next} {
			if n := count(got, want); n != 1 {
				t.Errorf("Codex gave its model %q %d times, want once: %q", want, n, got)
			}
		}
		if count(got, "(over 1m ago)") != 1 {
			t.Errorf("Codex gave its model the text from before the rewrite: %q", got)
		}
	})

	t.Run("a message for an ended session is taken back off the queue", func(t *testing.T) {
		t.Parallel()
		ended, tui := w.startCodex(t, "ended")
		const text = "too late"
		sent := w.send(t, ended.Title, text)
		w.waitFor(t, wait, "the message to be on the thread's queue", func() bool {
			return strings.Contains(w.queue(t, ended.ID), text)
		})
		tui.kill()
		if m := w.settled(t, <-sent); m.State != wire.StateFailed || m.Reason != "the session has ended" {
			t.Errorf("the message is %s (%s), want failed as the session has ended", m.State, m.Reason)
		}
		if q := w.queue(t, ended.ID); strings.Contains(q, text) {
			t.Errorf("the message is still on the thread's queue: %s", q)
		}
	})
}

// world is a workstation to run a harness on: its own home, broker and daemon, and a stub model.
type world struct {
	// t is the whole test's, which a harness started in one subtest runs on for.
	t                                 *testing.T
	home, codexHome, project, runtime string
	model                             *stubModel
	cl                                *client.Client
}

func newWorld(t *testing.T) *world {
	t.Helper()
	home := tempDir(t)
	w := &world{t: t, home: home, codexHome: filepath.Join(home, ".codex"), project: filepath.Join(home, "project"), runtime: tempDir(t)}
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
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))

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

// startCodex starts Codex as the README says to, with a title, group and roles in its environment,
// and waits until it is listed with them, in a turn that lasts until the model is released.
func (w *world) startCodex(t *testing.T, title string) (wire.Session, *tui) {
	t.Helper()
	ui := w.startTUI(t, []string{"AGENTBUS_TITLE=" + title, "AGENTBUS_GROUP=newest", "AGENTBUS_ROLES=reviewer,tester"},
		// The hooks are setup's own, and there is nobody to answer Codex's question about them.
		"codex", "--no-daemon", "--dangerously-bypass-hook-trust", holdPrompt(title))
	var s wire.Session
	w.waitFor(t, wait, "Codex to register as "+title+", busy", func() bool {
		if strings.Contains(ui.screen(), exited) {
			t.Fatal("Codex exited; its screen is below")
		}
		sessions, err := w.cl.Sessions(t.Context())
		i := slices.IndexFunc(sessions, func(s wire.Session) bool { return s.Title == title })
		if err != nil || i < 0 {
			return false
		}
		s = sessions[i]
		return s.Status == wire.StatusBusy
	})
	if s.Harness != wire.HarnessCodex || s.Group != "newest" || !slices.Equal(s.Roles, []string{"reviewer", "tester"}) {
		t.Fatalf("Codex registered as %+v, want its own group and roles", s)
	}
	return s, ui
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

// settled waits for a sent message's outcome.
func (w *world) settled(t *testing.T, m wire.Message) wire.Message {
	t.Helper()
	if m.ID == "" {
		t.FailNow() // send has said why
	}
	w.waitFor(t, wait, "the message's outcome", func() bool {
		if m.State != wire.StateQueued {
			return true
		}
		view, _, err := w.cl.Thread(t.Context(), m.Thread, 0, "")
		if err != nil {
			return false
		}
		if i := slices.IndexFunc(view.Messages, func(x wire.Message) bool { return x.ID == m.ID }); i >= 0 {
			m = view.Messages[i]
		}
		return m.State != wire.StateQueued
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

// queue is what Codex answers for a thread's queue, asked apart from the daemon's own adapter.
func (w *world) queue(t *testing.T, thread string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	cmd := exec.CommandContext(ctx, "codex", "app-server", "--disable", "hooks")
	stderr := &syncBuffer{}
	cmd.Stderr = stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stdin.Close()
		cancel()
		cmd.Wait()
	}()
	io.WriteString(stdin, `{"id":1,"method":"initialize","params":{"clientInfo":{"name":"newest","version":"1"},"capabilities":{"experimentalApi":true}}}
{"method":"initialized"}
`)
	fmt.Fprintf(stdin, `{"id":2,"method":"thread/queue/list","params":{"threadId":%q}}`+"\n", thread)
	sc := bufio.NewScanner(stdout)
	sc.Buffer(nil, 8<<20)
	for sc.Scan() {
		var resp struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if json.Unmarshal(sc.Bytes(), &resp) != nil || resp.ID == 0 {
			continue
		}
		if resp.Error != nil {
			t.Fatalf("Codex refused to list a thread's queue: %s", resp.Error)
		}
		if resp.ID == 2 {
			return string(resp.Result)
		}
	}
	t.Fatalf("Codex's app-server stopped before listing a thread's queue: %s", stderr)
	return ""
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
	for _, k := range []string{"PATH", "HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "CODEX_HOME"} {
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
