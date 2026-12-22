package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

// statusDaemon answers config as host1 and sessions with whatever sessions does.
func statusDaemon(t *testing.T, sessions http.HandlerFunc) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: wire.ProtocolVersion, Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID"}})
		case "/v1/sessions":
			sessions(w, r)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
}

func TestStatusOK(t *testing.T) {
	start(t)
	r := runCLI("", env, "status")
	if r.code != exitOK || r.stderr != "" {
		t.Fatalf("status = %d %q %q", r.code, r.stdout, r.stderr)
	}
	for _, want := range []string{"host1/alice", "host1", "protocol " + wire.ProtocolVersion, "this CLI " + version + ", " + wire.ProtocolVersion,
		"broker   reachable, history since " + brokerStart.Local().Format("2006-01-02 15:04") + "\n"} {
		if !strings.Contains(r.stdout, want) {
			t.Errorf("status output %q lacks %q", r.stdout, want)
		}
	}
}

func TestStatusJSON(t *testing.T) {
	start(t)
	r := runCLI("", env, "status", "--json")
	if r.code != exitOK {
		t.Fatalf("status --json = %d %q %q", r.code, r.stdout, r.stderr)
	}
	var got statusReport
	if err := json.Unmarshal([]byte(r.stdout), &got); err != nil {
		t.Fatalf("status --json printed %q: %v", r.stdout, err)
	}
	want := statusReport{OK: true, Host: "host1", DaemonProtocol: wire.ProtocolVersion, CLIRelease: version, CLIProtocol: wire.ProtocolVersion, Broker: true,
		BrokerHistory: &wire.History{Since: brokerStart}, Session: "host1/alice"}
	if got.BrokerHistory == nil || !got.BrokerHistory.Since.Equal(brokerStart) {
		t.Fatalf("status --json history = %+v, want since %v", got.BrokerHistory, brokerStart)
	}
	got.BrokerHistory = want.BrokerHistory
	if got != want {
		t.Fatalf("status --json = %+v, want %+v", got, want)
	}
}

// A daemon that reports its release has it printed beside its protocol, and the CLI's beside that.
func TestStatusDaemonRelease(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: wire.ProtocolVersion, Release: "v3.1.0", Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID"}})
		case "/v1/sessions":
			_ = json.NewEncoder(w).Encode([]wire.Session{{ID: "spammy-1", Host: "host1", Title: "alice", Status: wire.StatusIdle}})
		}
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })

	r := runCLI("", env, "status")
	want := fmt.Sprintf("daemon   host1, agentbus v3.1.0, protocol %s (this CLI %s, %s)\n", wire.ProtocolVersion, version, wire.ProtocolVersion)
	if r.code != exitOK || !strings.HasPrefix(r.stdout, want) {
		t.Fatalf("status = %d %q %q, want it to start %q", r.code, r.stdout, r.stderr, want)
	}
	r = runCLI("", env, "status", "--json")
	var got statusReport
	if err := json.Unmarshal([]byte(r.stdout), &got); err != nil || got.DaemonRelease != "v3.1.0" || got.CLIRelease != version {
		t.Fatalf("status --json = %q (%v), want both releases", r.stdout, err)
	}
}

// A daemon from before it reported its release reads as unknown, not as a failure.
func TestStatusDaemonWithoutRelease(t *testing.T) {
	start(t)
	r := runCLI("", env, "status")
	if r.code != exitOK || !strings.Contains(r.stdout, "agentbus unknown, protocol") {
		t.Fatalf("status = %d %q %q, want an unknown release", r.code, r.stdout, r.stderr)
	}
	r = runCLI("", env, "status", "--json")
	var got statusReport
	if err := json.Unmarshal([]byte(r.stdout), &got); err != nil || got.DaemonRelease != "" || strings.Contains(r.stdout, "daemonRelease") {
		t.Fatalf("status --json = %q (%v), want no daemon release", r.stdout, err)
	}
}

func TestStatusNotRunning(t *testing.T) {
	setConnect(t, func() (*http.Client, string, error) { return local.Client(filepath.Join(t.TempDir(), "absent")) })
	r := runCLI("", env, "status")
	if r.code != exitNotRunning || !strings.Contains(r.stderr, "start") {
		t.Fatalf("status = %d %q %q, want exit 3 and how to start it", r.code, r.stdout, r.stderr)
	}

	r = runCLI("", env, "status", "--json")
	var got statusReport
	if r.code != exitNotRunning || json.Unmarshal([]byte(r.stdout), &got) != nil || got.OK || got.Problem == "" {
		t.Fatalf("status --json = %d %q %q, want exit 3 and a problem", r.code, r.stdout, r.stderr)
	}
}

func TestStatusBlocked(t *testing.T) {
	setConnect(t, func() (*http.Client, string, error) { return nil, "", local.ErrBlocked })
	r := runCLI("", env, "status")
	if r.code != exitRefused || !strings.Contains(r.stderr, "sandbox") {
		t.Fatalf("status = %d %q %q, want exit 1 and the sandbox", r.code, r.stdout, r.stderr)
	}
}

func TestStatusProtocol(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrProtocol, Message: "protocol 9.0 isn't supported; this end speaks 1.0"})
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	r := runCLI("", env, "status")
	if r.code != exitRefused || !strings.Contains(r.stderr, "protocol") || !strings.Contains(r.stderr, "update") {
		t.Fatalf("status = %d %q %q, want exit 1 and to update", r.code, r.stdout, r.stderr)
	}
}

func TestStatusBrokerUnreachable(t *testing.T) {
	statusDaemon(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrInternal, Message: "the broker didn't answer: dial tcp: refused"})
	})
	r := runCLI("", env, "status")
	if r.code != exitRefused || !strings.Contains(r.stderr, "can't reach the broker") || !strings.Contains(r.stdout, "host1") {
		t.Fatalf("status = %d %q %q, want exit 1, the host, and the broker", r.code, r.stdout, r.stderr)
	}
}

func TestStatusBrokerRefuses(t *testing.T) {
	statusDaemon(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrUnauthorized, Message: "bad token"})
	})
	r := runCLI("", env, "status")
	if r.code != exitRefused || !strings.Contains(r.stderr, "can't reach the broker") || !strings.Contains(r.stderr, "bad token") {
		t.Fatalf("status = %d %q %q, want exit 1 and the broker's refusal", r.code, r.stdout, r.stderr)
	}
}

func TestStatusUnregistered(t *testing.T) {
	start(t)
	r := runCLI("", []string{"SPAMMY_SESSION_ID=nobody"}, "status")
	if r.code != exitRefused || !strings.Contains(r.stdout, "host1") || !strings.Contains(r.stderr, "isn't registered") ||
		!strings.Contains(r.stderr, "SessionStart hook") {
		t.Fatalf("status = %d %q %q, want exit 1, the host and the hook", r.code, r.stdout, r.stderr)
	}
}

func TestStatusNoIdentity(t *testing.T) {
	start(t)
	r := runCLI("", nil, "status")
	if r.code != exitRefused || !strings.Contains(r.stderr, "SPAMMY_SESSION_ID") {
		t.Fatalf("status = %d %q %q, want exit 1 naming the identity variables", r.code, r.stdout, r.stderr)
	}
}

func TestStatusGone(t *testing.T) {
	statusDaemon(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]wire.Session{{ID: "spammy-1", Host: "host1", Title: "alice", Status: wire.StatusGone}})
	})
	r := runCLI("", env, "status")
	if r.code != exitRefused || !strings.Contains(r.stderr, "host1/alice") || !strings.Contains(r.stderr, "ended") {
		t.Fatalf("status = %d %q %q, want exit 1 and that it ended", r.code, r.stdout, r.stderr)
	}
}
