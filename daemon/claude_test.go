package daemon

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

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

// A stop leaves a message queued when nothing was written, and unconfirmed once it was, without
// waiting for a session that is slow to close.
func TestClaudeDeliveryWhenTheDaemonStops(t *testing.T) {
	sock := filepath.Join(shortDir(t), "cc.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c := &claude{log: slog.New(slog.DiscardHandler), waiting: map[string]chan receipt{}}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	done := make(chan wire.State, 1)
	go func() {
		st, _ := c.deliver(ctx, wire.Handle{ClaudeSocket: sock}, wire.Message{ID: "m1"})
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
	stop()
	select {
	case st := <-done:
		if st != wire.StateUnconfirmed {
			t.Errorf("stopped after the write: %s, want unconfirmed", st)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery outlived the stop")
	}

	if st, reason := c.deliver(ctx, wire.Handle{ClaudeSocket: sock}, wire.Message{ID: "m2"}); st != wire.StateQueued {
		t.Errorf("stopped before the write: %s (%s), want queued", st, reason)
	}
}
