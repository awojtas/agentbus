package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/internal/standalone"
	"github.com/awojtas/agentbus/v3/wire"
)

// refusingBroker answers every request with e, and returns the join to it.
func refusingBroker(t *testing.T, status int, e wire.Error) standalone.Join {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(e)
	}))
	t.Cleanup(srv.Close)
	sum := sha256.Sum256(srv.Certificate().Raw)
	return standalone.Join{URL: srv.URL, Token: strings.Repeat("ab", 32), Cert: hex.EncodeToString(sum[:])}
}

func speaking(t *testing.T, protocol string) standalone.Join {
	return refusingBroker(t, http.StatusBadRequest, protocolRefusal(wire.ProtocolVersion, protocol))
}

func protocolRefusal(sent, speaks string) wire.Error {
	return wire.Error{Code: wire.ErrProtocol, Message: "protocol " + sent + " isn't supported; this end speaks " + speaks}
}

// Setup, joining or run again bare, and status each name what is wrong with the broker, and the
// machine to fix.
func TestBrokerProblem(t *testing.T) {
	for _, tc := range []struct {
		name  string
		join  func(t *testing.T) standalone.Join
		want  []string
		never []string
	}{
		{"older", func(t *testing.T) standalone.Join { return speaking(t, shifted(0, -1)) },
			[]string{"speaks protocol " + shifted(0, -1) + ", older than", wire.ProtocolVersion, "upgrade agentbus on the broker's machine first"},
			[]string{"token", "can't reach"}},
		{"oldmajor", func(t *testing.T) standalone.Join { return speaking(t, shifted(-1, 0)) },
			[]string{"older than", "upgrade agentbus on the broker's machine first"}, []string{"token", "can't reach"}},
		{"newer", func(t *testing.T) standalone.Join { return speaking(t, shifted(0, 2)) },
			[]string{"speaks protocol " + shifted(0, 2) + ", newer than", "upgrade agentbus on this workstation"},
			[]string{"token", "can't reach", "broker's machine"}},
		{"noname", func(t *testing.T) standalone.Join {
			j := speaking(t, "1.0")
			j.URL = "https://broker.invalid:7300"
			return j
		}, []string{"can't reach the broker at https://broker.invalid:7300"}, []string{"token"}},
		{"refused", func(t *testing.T) standalone.Join {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			j := speaking(t, "1.0")
			j.URL = "https://" + ln.Addr().String()
			ln.Close()
			return j
		}, []string{"can't reach the broker at https://127.0.0.1:"}, []string{"token"}},
		{"secret", func(t *testing.T) standalone.Join {
			return refusingBroker(t, http.StatusUnauthorized, wire.Error{Code: wire.ErrUnauthorized, Message: "missing or wrong bearer token"})
		}, []string{"current token", "`agentbus setup` on the broker's machine", "agentbus setup workstation <token>"}, []string{"can't reach"}},
		{"cert", func(t *testing.T) standalone.Join {
			j := speaking(t, "1.0")
			j.Cert = strings.Repeat("00", 32)
			return j
		}, []string{"certificate", "current token", "`agentbus setup` on the broker's machine"}, []string{"can't reach"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := machineHome(t)
			j := tc.join(t)
			check := func(place string, r result) {
				t.Helper()
				if r.code != exitRefused {
					t.Errorf("%s: exit %d, %q", place, r.code, r.stderr)
				}
				for _, w := range tc.want {
					if !strings.Contains(r.stderr, w) {
						t.Errorf("%s: %q doesn't say %q", place, r.stderr, w)
					}
				}
				for _, n := range tc.never {
					if strings.Contains(r.stderr, n) {
						t.Errorf("%s: %q says %q", place, r.stderr, n)
					}
				}
			}

			check("setup workstation", runCLI("", nil, "setup", "workstation", "--host", "ws1", j.String()))
			if _, err := standalone.LoadDaemon(); err == nil {
				t.Error("a refused join was saved")
			}

			if err := standalone.SaveDaemon(standalone.DaemonConfig{Host: "ws1", Join: j}); err != nil {
				t.Fatal(err)
			}
			if _, err := f.install("daemon", nil); err != nil {
				t.Fatal(err)
			}
			// Setup would replace a daemon that isn't answering yet.
			for deadline := time.Now().Add(startWait); !probe(daemonServesAny); time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the daemon didn't start")
				}
			}
			check("bare setup", runCLI("", nil, "setup"))
			check("status", runCLI("", nil, "status"))
		})
	}
}

// hostedDaemon is a daemon a host runs, speaking speaks, whose broker answers with e.
func hostedDaemon(t *testing.T, speaks string, status int, e wire.Error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/config" {
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: speaks, Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID"}})
			return
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(e)
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
}

// Where a host runs the daemon, setup can't fix the broker or the daemon, so status doesn't send
// anyone to it, even with a join left over from before the host.
func TestStatusHostedBrokerProblem(t *testing.T) {
	newer := shifted(0, 1)
	for _, tc := range []struct {
		name   string
		speaks string
		status int
		e      wire.Error
		want   string
	}{
		// The broker speaks this CLI's protocol, so only the daemon's shows the broker is older.
		{"older than the daemon", newer, http.StatusBadRequest, protocolRefusal(newer, wire.ProtocolVersion),
			"speaks protocol " + wire.ProtocolVersion + ", older than this workstation's " + newer + ": update the broker first"},
		{"newer", wire.ProtocolVersion, http.StatusBadRequest, protocolRefusal(wire.ProtocolVersion, shifted(1, 0)), "update what runs the daemon"},
		{"unreachable", wire.ProtocolVersion, http.StatusBadGateway, wire.Error{Code: wire.ErrInternal, Message: "the broker didn't answer: dial tcp: refused"},
			"can't reach the broker (dial tcp: refused)"},
		{"unauthorized", wire.ProtocolVersion, http.StatusUnauthorized, wire.Error{Code: wire.ErrUnauthorized, Message: "bad token"}, "what runs the daemon"},
		{"a proxy", wire.ProtocolVersion, http.StatusBadGateway, wire.Error{Message: "502 Bad Gateway"}, "502 Bad Gateway"},
		{"its own error", wire.ProtocolVersion, http.StatusInternalServerError, wire.Error{Code: wire.ErrInternal, Message: "disk full"}, "disk full"},
		{"unreadable protocol", wire.ProtocolVersion, http.StatusBadRequest, wire.Error{Code: wire.ErrProtocol, Message: "no"}, "refused this workstation's protocol"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			machineHome(t)
			stale := standalone.Join{URL: "https://old.example:7300", Token: strings.Repeat("ab", 32), Cert: strings.Repeat("cd", 32)}
			if err := standalone.SaveDaemon(standalone.DaemonConfig{Host: "host1", Join: stale}); err != nil {
				t.Fatal(err)
			}
			hostedDaemon(t, tc.speaks, tc.status, tc.e)
			r := runCLI("", env, "status")
			if r.code != exitRefused || !strings.Contains(r.stderr, tc.want) {
				t.Errorf("status = %d %q, want exit 1 saying %q", r.code, r.stderr, tc.want)
			}
			for _, n := range []string{"agentbus setup", "old.example"} {
				if strings.Contains(r.stderr, n) {
					t.Errorf("status says %q: %q", n, r.stderr)
				}
			}
		})
	}
}
