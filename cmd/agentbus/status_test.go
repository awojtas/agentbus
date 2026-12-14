package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v2/local"
	"github.com/awojtas/agentbus/v2/wire"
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
	for _, want := range []string{"host1/alice", "host1", "protocol " + wire.ProtocolVersion, "this CLI " + wire.ProtocolVersion} {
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
	want := statusReport{OK: true, Host: "host1", DaemonProtocol: wire.ProtocolVersion, CLIProtocol: wire.ProtocolVersion, Broker: true, Session: "host1/alice"}
	if got != want {
		t.Fatalf("status --json = %+v, want %+v", got, want)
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
