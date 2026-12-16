package main

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/awojtas/agentbus/v2/broker"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v2/internal/standalone"
)

func runStandalone(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(args, nil, strings.NewReader(""), &out, &errb)
	return code, out.String(), errb.String()
}

func TestBrokerTokenAndJoin(t *testing.T) {
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", home)
	t.Setenv("APPDATA", home)

	if code, _, stderr := runStandalone("daemon"); code != exitRefused || !strings.Contains(stderr, "daemon join") {
		t.Fatalf("daemon before joining: exit %d, %q", code, stderr)
	}
	if code, _, _ := runStandalone("daemon", "install"); code != exitRefused {
		t.Fatalf("daemon install before joining: exit %d", code)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- standalone.ServeBroker(ctx, ln, slog.New(slog.NewTextHandler(io.Discard, nil)), broker.DefaultRetention)
	}()
	t.Cleanup(func() { cancel(); <-done })

	code, stdout, stderr := runStandalone("broker", "token", "--url", "https://"+ln.Addr().String(), "--json")
	if code != exitOK {
		t.Fatalf("broker token: exit %d, %q", code, stderr)
	}
	var tok struct{ Token string }
	if err := json.Unmarshal([]byte(stdout), &tok); err != nil {
		t.Fatal(err)
	}
	j, err := standalone.ParseJoin(tok.Token)
	if err != nil {
		t.Fatal(err)
	}

	bad := j
	bad.Token = strings.Repeat("00", 32)
	if code, _, stderr := runStandalone("daemon", "join", bad.String(), "--host", "ws1"); code != exitRefused || !strings.Contains(stderr, "didn't take the token") {
		t.Fatalf("join with a wrong secret: exit %d, %q", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(home, "agentbus", "daemon.json")); !os.IsNotExist(err) {
		t.Fatalf("a refused join saved its config: %v", err)
	}
	if code, _, stderr := runStandalone("daemon", "join", "not-a-token"); code != exitRefused {
		t.Fatalf("join with garbage: exit %d, %q", code, stderr)
	}

	if code, stdout, stderr := runStandalone("daemon", "join", tok.Token, "--host", "ws1"); code != exitOK || !strings.Contains(stdout, "as ws1") {
		t.Fatalf("join: exit %d, %q %q", code, stdout, stderr)
	}
	cfg, err := standalone.LoadDaemon()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "ws1" || cfg.Join != j {
		t.Fatalf("saved %+v", cfg)
	}
}

func TestStandaloneUsage(t *testing.T) {
	for _, args := range [][]string{{"broker", "nope"}, {"daemon", "nope"}, {"daemon", "join"}, {"broker", "token", "extra"}} {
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
	if code, _, stderr := runStandalone("broker", "install", "--keep", "soon"); code != exitUsage || !strings.Contains(stderr, "90d") {
		t.Errorf("install with a bad --keep: exit %d, %q", code, stderr)
	}
}

func TestBrokerInstallCarriesItsFlags(t *testing.T) {
	if got := brokerServiceFlags("", keepFlag(broker.DefaultRetention)); len(got) != 0 {
		t.Errorf("the defaults carry %q", got)
	}
	got := strings.Join(brokerServiceFlags(":7400", 0), " ")
	if got != "--listen :7400 --keep 0d" {
		t.Errorf("carried %q", got)
	}
	if got := strings.Join(brokerServiceFlags("", keepFlag(30*24*time.Hour)), " "); got != "--keep 30d" {
		t.Errorf("carried %q", got)
	}
}
