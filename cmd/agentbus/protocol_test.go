package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v2/wire"
)

// skewedDaemon is start's fake daemon speaking protocol speaks: it refuses a caller it can't speak
// to as a real daemon does, and answers /v1/config whatever the caller speaks unless oldConfig, as a
// daemon from before that route was exempt does.
func skewedDaemon(t *testing.T, speaks string, oldConfig bool) *fakeDaemon {
	t.Helper()
	d := &fakeDaemon{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get(wire.ProtocolHeader); !accepts(speaks, v) && (oldConfig || r.URL.Path != "/v1/config") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrProtocol,
				Message: "protocol " + v + " isn't supported; this end speaks " + speaks})
			return
		}
		if r.URL.Path == "/v1/config" {
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: speaks, Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID"}})
			return
		}
		d.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	return d
}

// shifted is this build's protocol a major (at its minor 0) or a minor away.
func shifted(dMaj, dMin int) string {
	maj, min, _ := strings.Cut(wire.ProtocolVersion, ".")
	a, _ := strconv.Atoi(maj)
	b, _ := strconv.Atoi(min)
	if dMaj != 0 {
		return fmt.Sprintf("%d.0", a+dMaj)
	}
	return fmt.Sprintf("%d.%d", a, b+dMin)
}

func TestProtocolMismatch(t *testing.T) {
	older := shifted(-1, 0) // 1.0 against 2.4: the case workers hit on dev01
	newer := shifted(1, 0)
	cases := []struct {
		name      string
		daemon    string
		oldConfig bool
		want      []string
	}{
		{"daemon older", older, false, []string{"daemon speaks protocol " + older, "older than this CLI's " + wire.ProtocolVersion, "host", "agentbus daemon install", "a CLI that speaks " + older}},
		{"old daemon refuses config", older, true, []string{"daemon speaks protocol " + older, "older than this CLI's " + wire.ProtocolVersion}},
		{"daemon a minor behind", shifted(0, -1), false, []string{"daemon speaks protocol " + shifted(0, -1), "older than this CLI's"}},
		{"CLI older", newer, false, []string{"this CLI speaks protocol " + wire.ProtocolVersion, "older than the daemon's " + newer, "update this CLI"}},
		{"CLI two minors behind", shifted(0, 2), true, []string{"older than the daemon's " + shifted(0, 2), "update this CLI"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := skewedDaemon(t, tc.daemon, tc.oldConfig)
			for _, args := range [][]string{{"send", "host2/bob", "hi"}, {"list"}, {"reply", "t1", "ok"}, {"inbox"}} {
				r := runCLI("", env, args...)
				if r.code != exitRefused || strings.Count(r.stderr, "\n") != 1 {
					t.Fatalf("%s = %d %q, want exit %d and one line", args[0], r.code, r.stderr, exitRefused)
				}
				for _, w := range tc.want {
					if !strings.Contains(r.stderr, w) {
						t.Errorf("%s: %q doesn't say %q", args[0], r.stderr, w)
					}
				}
			}
			if len(d.sends) != 0 {
				t.Errorf("a refused send reached the daemon: %+v", d.sends)
			}

			// --json keeps the refusal's shape, with the same line as its message.
			r := runCLI("", env, "send", "host2/bob", "hi", "--json")
			var we wire.Error
			if err := json.Unmarshal([]byte(r.stderr), &we); err != nil || we.Code != wire.ErrProtocol || !strings.Contains(we.Message, tc.want[0]) {
				t.Errorf("send --json = %q (%v)", r.stderr, err)
			}

			_, res := mcpCalls(t, env, `{"name":"send","arguments":{"to":"host2/bob","text":"hi"}}`)
			if !res[0].isError || !strings.Contains(res[0].text, tc.want[0]) {
				t.Errorf("mcp send = %+v, want an error saying %q", res[0], tc.want[0])
			}

			r = runCLI("", env, "status", "--json")
			var rep statusReport
			if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil {
				t.Fatalf("status --json = %q: %v", r.stdout, err)
			}
			if r.code != exitRefused || rep.OK || rep.DaemonProtocol != tc.daemon || rep.CLIProtocol != wire.ProtocolVersion ||
				!strings.Contains(rep.Problem, tc.want[0]) || rep.Broker {
				t.Errorf("status --json = %d %+v", r.code, rep)
			}
		})
	}
}

// The window the protocol allows, a CLI one minor behind its daemon, is no mismatch.
func TestProtocolWithinTheWindow(t *testing.T) {
	d := skewedDaemon(t, shifted(0, 1), true)
	if r := runCLI("", env, "send", "host2/bob", "hi"); r.code != exitOK || r.stderr != "" {
		t.Fatalf("send = %d %q", r.code, r.stderr)
	}
	if len(d.sends) != 1 {
		t.Fatalf("sends = %+v", d.sends)
	}
	if r := runCLI("", env, "status"); r.code != exitOK || r.stderr != "" {
		t.Fatalf("status = %d %q %q", r.code, r.stdout, r.stderr)
	}
}

// A protocol refusal the daemon passes on from the broker isn't the CLI's mismatch: it stays as the
// broker said it.
func TestProtocolRefusalFromBeyondTheDaemon(t *testing.T) {
	const broker = "protocol 2.1 isn't supported; this end speaks 7.0"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/config" {
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: wire.ProtocolVersion, Host: "host1", IdentityVars: []string{"SPAMMY_SESSION_ID"}})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrProtocol, Message: broker})
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	if r := runCLI("", env, "list"); r.code != exitRefused || r.stderr != broker+"\n" {
		t.Fatalf("list = %d %q, want the broker's refusal", r.code, r.stderr)
	}
}

func TestVersionProtocol(t *testing.T) {
	if r := runCLI("", env, "version"); r.code != 0 || r.stdout != "dev (protocol "+wire.ProtocolVersion+")\n" {
		t.Fatalf("version = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r := runCLI("", env, "version", "--json")
	var v map[string]string
	if err := json.Unmarshal([]byte(r.stdout), &v); err != nil || v["version"] != "dev" || v["protocol"] != wire.ProtocolVersion {
		t.Fatalf("version --json = %q (%v)", r.stdout, err)
	}
}

// A daemon protocol this CLI can't read gives no verdict on which side is older.
func TestProtocolMismatchNeedsAVersion(t *testing.T) {
	for _, v := range []string{"", "x", "2", "a.b"} {
		if m := protocolMismatch(v); m != "" {
			t.Errorf("protocolMismatch(%q) = %q, want none", v, m)
		}
	}
}
