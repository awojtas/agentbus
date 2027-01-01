package daemon

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	cc "github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/wire"
)

func TestClaudeStatus(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	c := &claude{dir: dir}
	// The test's own process stands in for the session, so it is alive.
	h := wire.Handle{PID: os.Getpid(), ClaudeSocket: "/run/cc.sock"}
	record := filepath.Join(dir, "sessions", strconv.Itoa(h.PID)+".json")

	for _, tc := range []struct {
		status string
		want   wire.SessionStatus
		wait   bool
	}{
		{"idle", wire.StatusIdle, false},
		// At its prompt with background shells running: it takes a message as a turn.
		{"shell", wire.StatusIdle, false},
		{"busy", wire.StatusBusy, false},
		{"waiting", wire.StatusBusy, true},
		{"something-new", wire.StatusBusy, false},
		{"", wire.StatusBusy, false},
	} {
		data := `{"status":"` + tc.status + `","messagingSocketPath":"/run/cc.sock"}`
		if err := os.WriteFile(record, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, wait := c.state(h); got != tc.want || wait != tc.wait {
			t.Errorf("status %q read as %s, waiting %t; want %s, %t", tc.status, got, wait, tc.want, tc.wait)
		}
	}
}

// A stop leaves a message queued when nothing was written, and gives one fully written until the
// daemon's time to settle is up, even for a session slow to close.
func TestClaudeDeliveryWhenTheDaemonStops(t *testing.T) {
	c, ln, h := claudeAt(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	settle, giveUp := context.WithCancel(context.Background())
	defer giveUp()

	done := make(chan wire.State, 1)
	go func() {
		st, _ := c.deliver(ctx, settle, h, wire.Message{ID: "m1"})
		done <- st
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	// Held open, as a session that never closes it does.
	defer conn.Close()
	r := bufio.NewReader(conn)
	for range 2 {
		if _, err := r.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}
	// Let the write return, or the stop can still cut it off.
	time.Sleep(50 * time.Millisecond)
	stop()
	select {
	case st := <-done:
		t.Fatalf("the stop ended the delivery, %s, with time left to settle it", st)
	case <-time.After(2 * shortReceiptWait):
	}
	giveUp()
	select {
	case st := <-done:
		if st != wire.StateUnconfirmed {
			t.Errorf("never answered for: %s, want unconfirmed", st)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery outlived its time to settle")
	}

	if st, reason := c.deliver(ctx, settle, h, wire.Message{ID: "m2"}); st != wire.StateQueued {
		t.Errorf("stopped before the write: %s (%s), want queued", st, reason)
	}
}

// A message cut off part-way can't be answered for, so the stop ends its delivery at once.
func TestStopCutsOffAMessagePartlyWritten(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go doesn't say how much of a write it cancelled on Windows was written")
	}
	c, ln, h := claudeAt(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan wire.State, 1)
	go func() {
		// More than the socket's buffers hold.
		st, _ := c.deliver(ctx, context.Background(), h, wire.Message{ID: "m1", Text: strings.Repeat("x", 16<<20)})
		done <- st
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	stop()
	select {
	case st := <-done:
		if st != wire.StateUnconfirmed {
			t.Errorf("cut off part-way: %s, want unconfirmed", st)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stop didn't cut the write off")
	}
}

// claudeAt is a claude adapter, and a session's socket for a test to serve itself.
func claudeAt(t *testing.T) (*claude, net.Listener, wire.Handle) {
	t.Helper()
	sock := filepath.Join(shortDir(t), "cc.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	c := &claude{log: slog.New(slog.DiscardHandler), waiting: map[string]chan receipt{}, sent: map[string]sentMessage{}}
	return c, ln, wire.Handle{ClaudeSocket: sock}
}

// Claude Code closes a named pipe, and only then, when it doesn't accept the token; otherwise it
// drops the message without a word.
func TestClaudePipeRefusal(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Claude Code's socket is a named pipe only on Windows")
	}
	wait := claudeReceiptWait
	claudeReceiptWait = 500 * time.Millisecond
	t.Cleanup(func() { claudeReceiptWait = wait })
	for _, tc := range []struct {
		name   string
		accept bool
		stop   bool
		want   wire.State
	}{
		{"accepted", true, false, wire.StateDelivered},
		{"refused", false, false, wire.StateFailed},
		{"accepted as the daemon stops", true, true, wire.StateDelivered},
		{"refused as the daemon stops", false, true, wire.StateFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sock, dir := cc.ReceiptPath(""), t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "sessions"), 0o700); err != nil {
				t.Fatal(err)
			}
			if _, err := cc.Vouch(dir, sock); err != nil {
				t.Fatal(err)
			}
			ln, err := cc.Listen(sock)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			held := make(chan cc.Conn, 1)
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				r := bufio.NewReader(conn)
				r.ReadString('\n')
				r.ReadString('\n')
				if tc.stop {
					// Let the write return, or the stop can still cut it off.
					time.Sleep(50 * time.Millisecond)
					stop()
					time.Sleep(50 * time.Millisecond)
				}
				if !tc.accept {
					conn.Close()
					return
				}
				held <- conn
			}()
			c := &claude{dir: dir, log: slog.New(slog.DiscardHandler), waiting: map[string]chan receipt{}, sent: map[string]sentMessage{}}
			st, reason := c.deliver(ctx, context.Background(), wire.Handle{ClaudeSocket: sock, ClaudeToken: "tok", PID: os.Getpid()}, wire.Message{ID: "m1"})
			if st != tc.want {
				t.Errorf("state = %s (%s), want %s", st, reason, tc.want)
			}
			if tc.accept {
				(<-held).Close()
			}
		})
	}
}

// On Windows Claude Code sends receipts only to a pipe with a key beside its session records, which
// must not outlive the daemon.
func TestReceiptKeyGoesWithTheDaemon(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Claude Code asks for a key only for a named pipe")
	}
	h := start(t)
	if m, err := h.send("m1", "recv", "hi"); err != nil || m.State != wire.StateDelivered {
		t.Fatalf("send = %+v, %v", m, err)
	}
	keys := func() []string {
		k, _ := filepath.Glob(filepath.Join(filepath.Dir(h.claude.record), "*.key"))
		return k
	}
	if k := keys(); len(k) != 2 {
		t.Errorf("keys while the daemon runs = %q, want the session's and the daemon's", k)
	}
	h.stop()
	if k := keys(); len(k) != 1 {
		t.Errorf("keys after the daemon stopped = %q, want the session's only", k)
	}
}

// The session's own token would be accepted, but would skip its person's approval.
func TestNoKeyFailsAMessageToAPipe(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Claude Code's socket is a named pipe only on Windows")
	}
	h := start(t)
	keys, err := filepath.Glob(filepath.Join(h.claudeDir(), "sessions", "*.key"))
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if err := os.Remove(k); err != nil {
			t.Fatal(err)
		}
	}
	m, err := h.send("m1", "recv", "hi")
	if err != nil || m.State != wire.StateFailed || !strings.Contains(m.Reason, "key") {
		t.Errorf("send = %+v, %v, want it failed for want of the session's key", m, err)
	}
}
