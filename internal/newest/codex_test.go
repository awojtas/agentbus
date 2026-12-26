//go:build linux

package newest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/internal/setup"
	"github.com/awojtas/agentbus/v3/wire"
)

// rewriteWait bounds the wait for a queued message's first rewrite, a minute after it was sent.
const rewriteWait = 90 * time.Second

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

	t.Run("a withdrawn message never reaches the model", func(t *testing.T) {
		t.Parallel()
		s, _ := w.startCodex(t, "withdrawn")
		const text = "no longer true"
		sent := w.send(t, s.Title, text)
		w.waitFor(t, wait, "the message to be on the thread's queue", func() bool {
			return strings.Contains(w.queue(t, s.ID), text)
		})
		inbox, err := w.cl.Inbox(t.Context(), wire.InboxRequest{From: wire.Identity{senderVar: "sender"}})
		i := slices.IndexFunc(inbox, func(m wire.Message) bool { return m.Text == text })
		if err != nil || i < 0 {
			t.Fatalf("inbox = %+v, %v", inbox, err)
		}
		w.withdrawn(t, inbox[i].ID)
		<-sent
		w.model.release(s.Title)
		const next = "after the withdrawal"
		if m := w.settled(t, <-w.send(t, s.Title, next)); m.State != wire.StateDelivered {
			t.Fatalf("the next message is %s (%s), want delivered", m.State, m.Reason)
		}
		var got []string
		w.waitFor(t, wait, "a turn with the next message", func() bool {
			got = w.model.conversation(next)
			return got != nil
		})
		if count(got, text) != 0 {
			t.Errorf("Codex gave its model a withdrawn message: %q", got)
		}
	})

	t.Run("a withdrawal that races a turn is told the truth", func(t *testing.T) {
		t.Parallel()
		s, _ := w.startCodex(t, "racing")
		w.model.release(s.Title)
		// How long Codex leaves a message queued, so the withdrawals land around the moment it takes one.
		began := time.Now()
		if m := w.settled(t, <-w.send(t, s.Title, "no race")); m.State != wire.StateDelivered {
			t.Fatalf("the message is %s (%s), want delivered", m.State, m.Reason)
		}
		took := time.Since(began)
		outcomes := map[wire.State]int{}
		for i := range 6 {
			text := fmt.Sprintf("race %d.", i)
			sent := w.send(t, s.Title, text)
			var id string
			w.waitFor(t, wait, "the message to be at the broker", func() bool {
				inbox, err := w.cl.Inbox(t.Context(), wire.InboxRequest{From: wire.Identity{senderVar: "sender"}})
				i := slices.IndexFunc(inbox, func(m wire.Message) bool { return m.Text == text })
				if err != nil || i < 0 {
					return false
				}
				id = inbox[i].ID
				return true
			})
			time.Sleep(took * time.Duration(i+1) / 6)
			w.cl.Withdraw(t.Context(), wire.WithdrawRequest{ID: id, From: wire.Identity{senderVar: "sender"}})
			m := w.settled(t, <-sent)
			outcomes[m.State]++
			// Long enough for a turn Codex had started to reach the model.
			time.Sleep(2 * time.Second)
			if arrived := w.model.conversation(text) != nil; arrived != (m.State == wire.StateDelivered) {
				t.Errorf("%q is %s (%s), and reached the model = %t", text, m.State, m.Reason, arrived)
			}
		}
		t.Log(took, outcomes)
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
