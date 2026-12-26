//go:build linux || windows

package newest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	cc "github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/internal/setup"
	"github.com/awojtas/agentbus/v3/wire"
)

// TestClaudeCode checks what agentbus relies on in the claude on PATH. Its subtests are named as
// TestCodex's are.
func TestClaudeCode(t *testing.T) {
	if os.Getenv("AGENTBUS_NEWEST") != "claude" {
		t.Skip("AGENTBUS_NEWEST=claude runs this against the claude on PATH, which on Linux needs tmux too")
	}
	w := newWorld(t)
	if err := os.MkdirAll(w.claudeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// The questions Claude Code asks a person before its first turn, answered.
	// It names a project's folder with forward slashes, on Windows too.
	writeFile(t, filepath.Join(w.claudeDir, ".claude.json"), fmt.Sprintf(
		`{"hasCompletedOnboarding":true,"theme":"dark","projects":{%q:{"hasTrustDialogAccepted":true}}}`, filepath.ToSlash(w.project)))
	writeFile(t, filepath.Join(w.claudeDir, "settings.json"), `{"skipDangerousModePermissionPrompt":true}`)
	if _, err := setup.Install(); err != nil {
		t.Fatalf("agentbus setup: %v", err)
	}

	var busy wire.Session
	if !t.Run("the hook registers the session with its own title, group and roles", func(t *testing.T) {
		busy, _ = w.startClaude(t, "busy", holdPrompt("busy"))
	}) {
		return
	}

	t.Run("the session's record shows it busy in a turn", func(t *testing.T) { w.recordShows(t, busy, "busy") })
	const first, second, withdrawn = "the first message", "the second message", "the withdrawn message"
	var waiting wire.Message
	t.Run("a message waits for a busy session", func(t *testing.T) {
		// The send answers once the broker stops waiting for a delivery.
		waiting = <-w.send(t, busy.Title, first)
		if waiting.State != wire.StateQueued || w.model.conversation(first) != nil {
			t.Fatalf("the message is %s (%s), want queued until the turn ends", waiting.State, waiting.Reason)
		}
	})
	t.Run("a message withdrawn while it waits is taken back", func(t *testing.T) {
		m := <-w.send(t, busy.Title, withdrawn)
		w.withdrawn(t, m.ID)
	})
	w.model.release(busy.Title)
	t.Run("a message that waited is delivered once the turn ends", func(t *testing.T) {
		w.delivered(t, w.settled(t, waiting), first)
	})
	t.Run("the session's record shows it idle after a turn", func(t *testing.T) { w.recordShows(t, busy, "idle") })
	t.Run("a message is delivered to an idle session", func(t *testing.T) {
		w.delivered(t, w.settled(t, <-w.send(t, busy.Title, second)), second)
	})

	t.Run("a withdrawn message never reaches the model", func(t *testing.T) {
		if w.model.conversation(withdrawn) != nil {
			t.Error("Claude Code gave its model a message that was withdrawn")
		}
	})

	t.Run("a held message shows held then delivered once approved", func(t *testing.T) {
		const text = "a message to approve"
		m, ui := w.hold(t, "approved", text)
		w.answer(t, ui, "Deliver this message")
		w.delivered(t, w.after(t, wire.StateHeld, m), text)
	})
	t.Run("a held message shows held then failed once denied", func(t *testing.T) {
		const text = "a message to deny"
		m, ui := w.hold(t, "denied", text)
		w.answer(t, ui, "Deny")
		if m = w.after(t, wire.StateHeld, m); m.State != wire.StateFailed {
			t.Errorf("the message is %s (%s), want failed", m.State, m.Reason)
		}
		if w.model.conversation(text) != nil {
			t.Error("Claude Code gave its model a message that was denied")
		}
	})
}

// hold sends text to a new session that holds it for its person: one that asks them nothing, since
// agentbus claims no permission mode for a message's sender.
func (w *world) hold(t *testing.T, title, text string) (wire.Message, *tui) {
	t.Helper()
	s, ui := w.startClaude(t, title, "--dangerously-skip-permissions")
	w.recordShows(t, s, "idle")
	m := w.settled(t, <-w.send(t, title, text))
	if m.State != wire.StateHeld || w.model.conversation(text) != nil {
		t.Fatalf("the message is %s (%s), want held until its person answers", m.State, m.Reason)
	}
	return m, ui
}

// delivered checks that m is, and that a turn has its text, once.
func (w *world) delivered(t *testing.T, m wire.Message, text string) {
	t.Helper()
	if m.State != wire.StateDelivered {
		t.Fatalf("the message is %s (%s), want delivered", m.State, m.Reason)
	}
	var got []string
	w.waitFor(t, wait, "a turn with the message", func() bool {
		got = w.model.conversation(text)
		return got != nil
	})
	if n := count(got, text); n != 1 {
		t.Errorf("Claude Code gave its model %q %d times, want once: %q", text, n, got)
	}
}

// answer picks the option that starts with label in the question about a held message. Claude Code
// ignores a key pressed as the question appears, so it presses until the question has gone.
func (w *world) answer(t *testing.T, ui *tui, label string) {
	t.Helper()
	w.waitFor(t, wait, "Claude Code to offer "+label, func() bool { return strings.Contains(ui.screen(), label) })
	w.waitFor(t, wait, "Claude Code to take the answer "+label, func() bool {
		switch screen := ui.screen(); {
		case !strings.Contains(screen, label):
			return true
		case strings.Contains(screen, "❯ "+label), strings.Contains(screen, "> "+label): // Windows has the second
			ui.press(t, "Enter")
		default:
			ui.press(t, "Down")
		}
		return false
	})
}

// startClaude starts Claude Code with a title, group and roles in its environment, and waits until its
// hook has registered it with them.
func (w *world) startClaude(t *testing.T, title string, args ...string) (wire.Session, *tui) {
	t.Helper()
	ui := w.startTUI(t, []string{
		"AGENTBUS_TITLE=" + title, "AGENTBUS_GROUP=newest", "AGENTBUS_ROLES=reviewer,tester",
		"ANTHROPIC_BASE_URL=" + w.model.URL,
		// Not a credential: Claude Code asks for a sign-in unless it has some token to send.
		"ANTHROPIC_AUTH_TOKEN=stub",
		"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1", "DISABLE_AUTOUPDATER=1",
	}, append([]string{"claude"}, args...)...)
	var s wire.Session
	w.waitFor(t, wait, "Claude Code to register as "+title, func() bool {
		if strings.Contains(ui.screen(), exited) {
			t.Fatal("Claude Code exited; its screen is below")
		}
		sessions, err := w.cl.Sessions(t.Context())
		i := slices.IndexFunc(sessions, func(s wire.Session) bool { return s.Title == title })
		if err != nil || i < 0 {
			return false
		}
		s = sessions[i]
		return true
	})
	if s.Harness != wire.HarnessClaude || s.Group != "newest" || !slices.Equal(s.Roles, []string{"reviewer", "tester"}) {
		t.Fatalf("Claude Code registered as %+v, want its own group and roles", s)
	}
	return s, ui
}

// recordShows waits for Claude Code's own record of the session to give a status. The daemon takes one
// it can't read as busy, so its list alone wouldn't show that the record had changed.
func (w *world) recordShows(t *testing.T, s wire.Session, status string) {
	t.Helper()
	// A Claude Code session's ID is its messaging socket.
	pid := cc.PID(s.ID, func() int { return 0 })
	path := filepath.Join(w.claudeDir, "sessions", strconv.Itoa(pid)+".json")
	w.waitFor(t, wait, path+" to say "+status, func() bool {
		var rec struct {
			Status string `json:"status"`
		}
		data, err := os.ReadFile(path)
		return err == nil && json.Unmarshal(data, &rec) == nil && rec.Status == status
	})
}
