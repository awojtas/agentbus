package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	go func() { done <- standalone.ServeBroker(ctx, ln, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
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
