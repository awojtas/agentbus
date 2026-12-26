package newest

import (
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const exeName = "agentbus"

// setHome points what finds a person's files, and the daemon's, at the world's own.
func (w *world) setHome(t *testing.T) {
	t.Setenv("HOME", w.home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(w.home, ".config"))
	t.Setenv("XDG_RUNTIME_DIR", w.runtime)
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
