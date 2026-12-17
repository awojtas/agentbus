package daemon

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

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
	}{
		{"idle", wire.StatusIdle},
		// At its prompt with background shells running: it takes a message as a turn.
		{"shell", wire.StatusIdle},
		{"busy", wire.StatusBusy},
		{"waiting", wire.StatusBusy},
		{"something-new", wire.StatusBusy},
		{"", wire.StatusBusy},
	} {
		data := `{"status":"` + tc.status + `","messagingSocketPath":"/run/cc.sock"}`
		if err := os.WriteFile(record, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := c.status(h); got != tc.want {
			t.Errorf("status %q read as %s, want %s", tc.status, got, tc.want)
		}
	}
}
