package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

// restart points connect at a daemon that takes one send and drops its connection, answers nothing
// for the next away connects, then is back, on another address, as the daemon after. An away below
// zero never comes back. It returns the daemon that dropped the send.
func restart(t *testing.T, away int, after http.Handler) *fakeDaemon {
	t.Helper()
	before := &fakeDaemon{}
	var dropped atomic.Bool
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if dropped.Load() {
			panic(http.ErrAbortHandler)
		}
		if r.URL.Path == "/v1/send" {
			dropped.Store(true)
			before.ServeHTTP(httptest.NewRecorder(), r)
			panic(http.ErrAbortHandler)
		}
		before.ServeHTTP(w, r)
	}))
	t.Cleanup(first.Close)
	second := httptest.NewServer(after)
	t.Cleanup(second.Close)
	connects := 0
	setConnect(t, func() (*http.Client, string, error) {
		connects++
		switch {
		case connects == 1:
			return first.Client(), first.URL, nil
		case away < 0 || connects <= 1+away:
			return nil, "", fmt.Errorf("%w: no socket", local.ErrNotRunning)
		}
		return second.Client(), second.URL, nil
	})
	return before
}

// posted is the sends d has had, read under its lock: a dropped connection orders nothing.
func (d *fakeDaemon) posted() []wire.SendRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sends
}

func setCallTimeout(t *testing.T, d time.Duration) {
	old := callTimeout
	callTimeout = d
	t.Cleanup(func() { callTimeout = old })
}

func TestSendAcrossADaemonRestart(t *testing.T) {
	for _, args := range [][]string{{"send", "host2/bob", "hi"}, {"send", "--role", "sre", "hi"}, {"reply", "t9", "ok"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			after := &fakeDaemon{}
			before := restart(t, 2, after)
			r := runCLI("", env, args...)
			if r.code != 0 || r.stderr != "" {
				t.Fatalf("%v = %d %q %q", args, r.code, r.stdout, r.stderr)
			}
			if len(before.posted()) != 1 || len(after.posted()) != 1 || before.posted()[0].ID != after.posted()[0].ID || !strings.HasPrefix(r.stdout, "sent "+after.posted()[0].ID+" · thread ") {
				t.Fatalf("printed %q after posts %+v then %+v, want one each with the same ID", r.stdout, before.posted(), after.posted())
			}
		})
	}
}

// Why a message is queued is read from the daemon that is back, not the one that went.
func TestQueuedAcrossADaemonRestart(t *testing.T) {
	after := &fakeDaemon{queue: true, sessions: []wire.Session{{ID: "s2", Host: "host2", Title: "bob", Status: wire.StatusBusy, LastSeen: sent}}}
	restart(t, 0, after)
	r := runCLI("", env, "reply", "t9", "ok")
	if r.code != 0 || !strings.Contains(r.stdout, "host2/bob is busy") {
		t.Fatalf("reply = %d %q %q", r.code, r.stdout, r.stderr)
	}
}

// refuseSends answers the first n sends with e, and everything else as d does.
func refuseSends(d *fakeDaemon, n int, code int, e wire.Error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/send" && n != 0 {
			n--
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(e)
			return
		}
		d.ServeHTTP(w, r)
	})
}

// A daemon listens before it knows the sessions its host lists.
func TestUnknownSenderAfterADaemonRestart(t *testing.T) {
	after := &fakeDaemon{}
	before := restart(t, 0, refuseSends(after, 2, 403, wire.Error{Code: wire.ErrUnknownSender, Message: "this session isn't registered"}))
	r := runCLI("", env, "send", "host2/bob", "hi")
	if r.code != 0 || !sentLine.MatchString(r.stdout) || len(after.posted()) != 1 || after.posted()[0].ID != before.posted()[0].ID {
		t.Fatalf("send = %d %q %q; sent %+v", r.code, r.stdout, r.stderr, after.posted())
	}
}

func TestSendMayHaveBeenSent(t *testing.T) {
	refusing := func(code int, e wire.Error) http.Handler { return refuseSends(&fakeDaemon{}, -1, code, e) }
	for _, tc := range []struct {
		name  string
		away  int
		after http.Handler
	}{
		{"never back", -1, &fakeDaemon{}},
		{"sender never known", 0, refusing(403, wire.Error{Code: wire.ErrUnknownSender, Message: "this session isn't registered"})},
		// The daemon that is back knows only of its own attempts.
		{"broker away", 0, refusing(502, wire.Error{Code: wire.ErrInternal, Message: "the broker didn't answer: refused; nothing was sent: send it again in a few minutes"})},
		{"back on another protocol", 0, refusing(400, wire.Error{Code: wire.ErrProtocol, Message: "protocol 2.10 isn't supported; this end speaks 9.0"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, args := range [][]string{{"send", "host2/bob", "hi"}, {"reply", "t9", "ok", "--json"}} {
				setCallTimeout(t, 700*time.Millisecond)
				restart(t, tc.away, tc.after)
				wantUnsure(t, runCLI("", env, args...))
			}
		})
	}
}

// A daemon that takes a send and never answers leaves it as unknown as one that drops it.
func TestSendTimesOut(t *testing.T) {
	setCallTimeout(t, 300*time.Millisecond)
	d := &fakeDaemon{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/send" {
			d.ServeHTTP(httptest.NewRecorder(), r)
			<-r.Context().Done()
			return
		}
		d.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	wantUnsure(t, runCLI("", env, "send", "host2/bob", "hi"))
}

func wantUnsure(t *testing.T, r result) {
	t.Helper()
	if r.code != exitRefused || r.stdout != "" || !strings.Contains(r.stderr, "may have been sent") || !strings.Contains(r.stderr, "agentbus threads") ||
		strings.Contains(r.stderr, "EOF") || strings.Contains(r.stderr, "nothing was sent") {
		t.Errorf("= %d %q %q", r.code, r.stdout, r.stderr)
	}
}

// Once the broker can be asked, its refusal is the answer: it looks for the ID before refusing.
func TestRefusedAfterADaemonRestart(t *testing.T) {
	after := &fakeDaemon{}
	restart(t, 0, after)
	r := runCLI("", env, "reply", "nope", "ok")
	if r.code != exitRefused || r.stderr != "no thread nope\n" || len(after.posted()) != 1 {
		t.Fatalf("reply = %d %q", r.code, r.stderr)
	}
}

// A send that never reached a daemon wasn't sent, so it isn't retried or called unsure.
func TestSendFindsNoDaemon(t *testing.T) {
	d := &fakeDaemon{}
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		d.ServeHTTP(w, r)
		srv.Listener.Close()
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	r := runCLI("", env, "send", "host2/bob", "hi")
	if r.code != exitNotRunning || r.stderr != "agentbus daemon isn't running on this host\n" || len(d.posted()) != 0 {
		t.Fatalf("send = %d %q", r.code, r.stderr)
	}
}
