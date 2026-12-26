package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

func runStandalone(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(args, nil, strings.NewReader(""), &out, &errb)
	return code, out.String(), errb.String()
}

func TestDaemonBeforeJoining(t *testing.T) {
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("APPDATA", home)
	if code, _, stderr := runStandalone("daemon"); code != exitRefused || !strings.Contains(stderr, "agentbus setup") {
		t.Fatalf("daemon before joining: exit %d, %q", code, stderr)
	}
}

func TestStandaloneUsage(t *testing.T) {
	for _, args := range [][]string{{"broker", "install"}, {"broker", "token"}, {"daemon", "join"}, {"daemon", "install"}} {
		if code, _, _ := runStandalone(args...); code != exitUsage {
			t.Errorf("%q: exit %d, want %d", args, code, exitUsage)
		}
	}
}

func TestKeepFlag(t *testing.T) {
	for in, want := range map[string]time.Duration{"90d": 90 * 24 * time.Hour, "0": 0, "0d": 0, "36h": 36 * time.Hour} {
		var k keepFlag
		if err := k.Set(in); err != nil || time.Duration(k) != want {
			t.Errorf("--keep %s: %v, %v; want %v", in, time.Duration(k), err, want)
		}
	}
	for _, in := range []string{"", "-1d", "-2h", "90", "d", "1.5d", "99999999999d"} {
		var k keepFlag
		if err := k.Set(in); err == nil {
			t.Errorf("--keep %q was taken as %v", in, time.Duration(k))
		}
	}
	if got := keepFlag(broker.DefaultRetention).String(); got != "90d" {
		t.Errorf("the default reads %q", got)
	}
	if got := keepFlag(36 * time.Hour).String(); got != "36h0m0s" {
		t.Errorf("36h reads %q", got)
	}
	if code, _, stderr := runStandalone("setup", "broker", "--keep", "soon"); code != exitUsage || !strings.Contains(stderr, "90d") {
		t.Errorf("setup broker with a bad --keep: exit %d, %q", code, stderr)
	}
}

func TestBrokerServiceCarriesKeep(t *testing.T) {
	if got := brokerServiceFlags(keepFlag(broker.DefaultRetention)); len(got) != 0 {
		t.Errorf("the defaults carry %q", got)
	}
	if got := strings.Join(brokerServiceFlags(0), " "); got != "--keep 0d" {
		t.Errorf("carried %q", got)
	}
	if got := strings.Join(brokerServiceFlags(keepFlag(30*24*time.Hour)), " "); got != "--keep 30d" {
		t.Errorf("carried %q", got)
	}
}

// A service whose binary an upgrade replaces stops what it runs and exits for its service manager
// to start the upgrade.
func TestServeFollowsAnUpgrade(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "agentbus")
	if err := os.WriteFile(bin, []byte("the upgrade"), 0o755); err != nil {
		t.Fatal(err)
	}
	oldCheck, oldBuild := upgradeCheck, runningBuild
	upgradeCheck, runningBuild = 5*time.Millisecond, func() (string, error) { return "the running build", nil }
	t.Cleanup(func() { upgradeCheck, runningBuild = oldCheck, oldBuild })

	c := &cli{stdout: io.Discard, stderr: io.Discard}
	stopped := false
	code := c.serve("daemon", "", bin, func(ctx context.Context, _ *slog.Logger) error {
		select {
		case <-ctx.Done():
			stopped = true
		case <-time.After(5 * time.Second):
		}
		return nil
	})
	if code != exitUpgraded || !stopped {
		t.Fatalf("serve = %d, stopped %v; want %d and stopped", code, stopped, exitUpgraded)
	}
}

func TestBrokerBackup(t *testing.T) {
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("APPDATA", home)
	out := filepath.Join(t.TempDir(), "copy.db")
	if code, _, stderr := runStandalone("broker", "backup", out); code != exitRefused || !strings.Contains(stderr, "no broker database") {
		t.Fatalf("backup with no broker: exit %d, %q", code, stderr)
	}

	dir := filepath.Join(home, "agentbus", "broker")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := broker.Open(filepath.Join(dir, "broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	code, stdout, stderr := runStandalone("broker", "backup", out)
	if code != exitOK || !strings.Contains(stdout, out) || !strings.Contains(stdout, "0 threads") {
		t.Fatalf("backup: exit %d, %q, %q", code, stdout, stderr)
	}
	keys := filepath.Join(dir, "keys.pem")
	if !strings.Contains(stdout, "leaves out") || !strings.Contains(stdout, keys) {
		t.Errorf("backup doesn't say it leaves out %s: %q", keys, stdout)
	}
	out2 := filepath.Join(t.TempDir(), "copy.db")
	code, stdout, stderr = runStandalone("broker", "backup", "--json", out2)
	var got struct {
		Path, Keys string
		Threads    int
	}
	if err := json.Unmarshal([]byte(stdout), &got); code != exitOK || err != nil || got.Path != out2 || got.Keys != keys {
		t.Errorf("backup --json: exit %d, %v, %q, %q", code, err, stdout, stderr)
	}
	c, err := broker.Open(out)
	if err != nil {
		t.Fatalf("opening the copy: %v", err)
	}
	c.Close()
	if code, _, stderr := runStandalone("broker", "backup", out); code != exitRefused || !strings.Contains(stderr, "exists") {
		t.Fatalf("backup over a file: exit %d, %q", code, stderr)
	}
	if code, _, _ := runStandalone("broker", "backup"); code != exitUsage {
		t.Fatalf("backup with no file: exit %d", code)
	}
}

func TestBrokerEndHost(t *testing.T) {
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("APPDATA", home)
	if code, _, stderr := runStandalone("broker", "end-host", "lost"); code != exitRefused || !strings.Contains(stderr, "no broker database") {
		t.Fatalf("end-host with no broker: exit %d, %q", code, stderr)
	}
	dir := filepath.Join(home, "agentbus", "broker")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := broker.Open(filepath.Join(dir, "broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	// Left open, as a running broker has it.
	defer s.Close()
	srv := httptest.NewServer(broker.NewServer(s).Handler())
	defer srv.Close()
	b := client.NewBroker(srv.Client(), srv.URL, "")
	report := func(host, id string) {
		t.Helper()
		if err := b.Sync(context.Background(), host, []wire.Report{{ID: id, Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusIdle}}); err != nil {
			t.Fatal(err)
		}
	}
	report("lost", "b1")
	if code, _, stderr := runStandalone("broker", "end-host", "lost"); code != exitRefused || !strings.Contains(stderr, "still reporting") {
		t.Fatalf("end-host on a machine still reporting: exit %d, %q", code, stderr)
	}
	db, err := sql.Open("sqlite", filepath.Join(dir, "broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE sessions SET last_seen = ?`, time.Now().Add(-time.Hour).UnixNano()); err != nil {
		t.Fatal(err)
	}
	if code, stdout, stderr := runStandalone("broker", "end-host", "lost"); code != exitOK || !strings.Contains(stdout, "ended 1 sessions on lost") {
		t.Fatalf("end-host: exit %d, %q, %q", code, stdout, stderr)
	}
	list, err := b.Sessions(context.Background())
	if err != nil || len(list) != 1 || list[0].Status != wire.StatusGone {
		t.Fatalf("the running broker lists %+v, %v", list, err)
	}
	if code, _, stderr := runStandalone("broker", "end-host", "lost"); code != exitRefused || !strings.Contains(stderr, "no live sessions") {
		t.Fatalf("end-host again: exit %d, %q", code, stderr)
	}
	if code, _, _ := runStandalone("broker", "end-host"); code != exitUsage {
		t.Fatalf("end-host with no host: exit %d", code)
	}
}
