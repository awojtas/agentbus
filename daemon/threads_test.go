package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

func TestAPersonReadsPostsAndMutesThroughTheDaemon(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	m, err := h.send("m1", "recv", "hello")
	if err != nil || m.State != wire.StateDelivered {
		t.Fatalf("send = %+v, %v", m, err)
	}
	<-h.claude.got

	page, err := h.cl.Threads(ctx, "recv", "", 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread {
		t.Fatalf("threads = %+v, %v", page, err)
	}
	v, ver, err := h.cl.Thread(ctx, m.Thread, 0, "")
	if err != nil || len(v.Messages) != 1 || v.Messages[0].State != wire.StateDelivered || ver == "" {
		t.Fatalf("thread = %+v %q, %v", v, ver, err)
	}

	// An agent can't post or mute as a person.
	agent := wire.Identity{idVar: "s1"}
	var we *wire.Error
	if _, err := h.cl.Post(ctx, m.Thread, wire.PersonPostRequest{ID: "p0", From: agent, To: "recv", Text: "x"}); !errors.As(err, &we) || we.Code != wire.ErrNotPerson {
		t.Fatalf("a post from a session: %v, want not_a_person", err)
	}
	if err := h.cl.Mute(ctx, wire.MuteRequest{From: agent, Thread: m.Thread, Muted: true}); !errors.As(err, &we) || we.Code != wire.ErrNotPerson {
		t.Fatalf("a mute from a session: %v, want not_a_person", err)
	}

	// A person's post reaches the session marked as theirs, with where a reply goes.
	posted, err := h.cl.Post(ctx, m.Thread, wire.PersonPostRequest{ID: "p1", To: "recv", Text: "over to you"})
	if err != nil || len(posted) != 1 || !posted[0].Person {
		t.Fatalf("post = %+v, %v", posted, err)
	}
	lines := <-h.claude.got
	content := lines[1]["message"].(map[string]any)["content"].(string)
	for _, want := range []string{`from-name="a person"`, "[message from a person, who reads this thread · thread " + m.Thread, "over to you"} {
		if !strings.Contains(content, want) {
			t.Errorf("content lacks %q:\n%s", want, content)
		}
	}
	if !sentNow.MatchString(content) {
		t.Errorf("the header doesn't end with when it was sent alone:\n%s", content)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		v, _, err := h.cl.Thread(ctx, m.Thread, 0, "")
		if err != nil {
			t.Fatal(err)
		}
		if last := v.Messages[len(v.Messages)-1]; last.ID == "p1" && last.State == wire.StateDelivered {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the post is %s (%s), want delivered", last.State, last.Reason)
		}
	}

	if err := h.cl.Mute(ctx, wire.MuteRequest{Thread: m.Thread, Muted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.cl.Send(ctx, wire.SendRequest{ID: "m2", From: agent, Thread: m.Thread, Text: "more"}); !errors.As(err, &we) || we.Code != wire.ErrMuted {
		t.Fatalf("a reply on a muted thread: %v, want muted", err)
	}
	if err := h.cl.Mute(ctx, wire.MuteRequest{Session: "h1/sender", Muted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.send("m3", "recv", "x"); !errors.As(err, &we) || we.Code != wire.ErrMuted {
		t.Fatalf("a send from a muted session: %v, want muted", err)
	}
}

func TestFailedThroughTheDaemon(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	m, err := h.send("m1", "recv", "hello")
	if err != nil {
		t.Fatal(err)
	}
	<-h.claude.got
	if err := h.bus.SetState(ctx, "m1", wire.StateUpdate{State: wire.StateFailed, Reason: "no pane"}); err != nil {
		t.Fatal(err)
	}
	page, err := h.cl.FailedThreads(ctx, "recv", "", time.Hour, 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread || page.Threads[0].Last.Reason != "no pane" {
		t.Fatalf("failed = %+v, %v", page, err)
	}
	var we *wire.Error
	if _, err := h.cl.FailedThreads(ctx, "", "", -time.Hour, 0); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Errorf("a negative period: %v, want bad_request", err)
	}
}

// A broker from before failed or queued refuses the daemon's protocol as newer, or, when it accepts it,
// ignores the parameter: the CLI should hear that the broker is too old, not get every thread.
func TestFailedAndQueuedFromABrokerTooOld(t *testing.T) {
	older := "2.5"
	if maj, min, ok := strings.Cut(wire.ProtocolVersion, "."); ok {
		n, _ := strconv.Atoi(min)
		older = maj + "." + strconv.Itoa(n-1)
	}
	reply := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(v)
	}
	for name, broker := range map[string]http.HandlerFunc{
		"older protocol": func(w http.ResponseWriter, r *http.Request) {
			reply(w, http.StatusBadRequest, wire.Error{Code: wire.ErrProtocol,
				Message: "protocol " + wire.ProtocolVersion + " isn't supported; this end speaks " + older})
		},
		"ignores the parameter": func(w http.ResponseWriter, r *http.Request) {
			reply(w, http.StatusOK, wire.ThreadPage{Threads: []wire.Thread{{ID: "t1", Last: wire.Message{State: wire.StateDelivered}}}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			bs := httptest.NewServer(broker)
			t.Cleanup(bs.Close)
			d := &daemon{cfg: Config{Broker: client.NewBroker(bs.Client(), bs.URL, "")}, reg: &registry{}}
			ds := httptest.NewServer(d.handler())
			t.Cleanup(ds.Close)
			cl := client.New(ds.Client(), ds.URL)
			_, failed := cl.FailedThreads(context.Background(), "", "", 0, 0)
			_, queued := cl.QueuedThreads(context.Background(), "", "", 0)
			for flag, err := range map[string]error{"--failed": failed, "--queued": queued} {
				var we *wire.Error
				if !errors.As(err, &we) || we.Code != wire.ErrUnsupported || !strings.Contains(we.Message, "broker is too old for threads "+flag) {
					t.Errorf("%s from a broker that %s: %v, want unsupported, too old", flag, name, err)
				}
			}
		})
	}
}

// A post isn't retried, so a broker that drops one leaves the person to check whether it went.
func TestAPostTheBrokerMayHaveTakenSaysSo(t *testing.T) {
	var status atomic.Int32
	h := startFronted(t, nil, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case !strings.HasSuffix(r.URL.Path, "/post"):
				next.ServeHTTP(w, r)
			case status.Load() != 0:
				http.Error(w, "<html>a proxy's error</html>", int(status.Load()))
			default:
				io.Copy(io.Discard, r.Body)
				hangUp(t, w)
			}
		})
	})
	// 0 drops the connection.
	for _, st := range []int32{0, http.StatusBadGateway} {
		status.Store(st)
		_, err := h.cl.Post(context.Background(), "t1", wire.PersonPostRequest{ID: "p1", Text: "hi"})
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrInternal || !strings.Contains(we.Message, "may have been sent: check `agentbus threads`") {
			t.Errorf("a post answered %d: %v, want one saying it may have been sent", st, err)
		}
	}
	// The proxy had no upstream to pass it to, so the post didn't go.
	status.Store(http.StatusServiceUnavailable)
	if _, err := h.cl.Post(context.Background(), "t1", wire.PersonPostRequest{ID: "p2", Text: "hi"}); err == nil || strings.Contains(err.Error(), "may have been sent") {
		t.Errorf("a post that didn't reach the broker: %v", err)
	}
}

func TestFindThroughTheDaemon(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	m, err := h.send("m1", "recv", "hello there")
	if err != nil {
		t.Fatal(err)
	}
	<-h.claude.got
	for _, c := range []struct {
		f    wire.ThreadFilter
		want int
	}{
		{wire.ThreadFilter{Text: "HELLO", NoReply: time.Hour, Session: "recv"}, 1},
		{wire.ThreadFilter{Text: "goodbye"}, 0},
		{wire.ThreadFilter{Group: "no such group"}, 0},
	} {
		page, err := h.cl.FindThreads(ctx, c.f, "", 0)
		if err != nil || len(page.Threads) != c.want || c.want == 1 && page.Threads[0].ID != m.Thread {
			t.Errorf("%+v = %+v, %v, want %d", c.f, page, err, c.want)
		}
	}
	for _, f := range []wire.ThreadFilter{{Text: strings.Repeat("x", wire.MaxSearch+1)}, {NoReply: -time.Hour}} {
		var we *wire.Error
		if _, err := h.cl.FindThreads(ctx, f, "", 0); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
			t.Errorf("%.40v: %v, want bad_request", f, err)
		}
	}
}

// A broker from before the filters refuses the daemon's protocol; the CLI should hear that the broker
// is too old.
func TestFindFromABrokerTooOld(t *testing.T) {
	bs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrProtocol,
			Message: "protocol " + wire.ProtocolVersion + " isn't supported; this end speaks 2.11"})
	}))
	t.Cleanup(bs.Close)
	d := &daemon{cfg: Config{Broker: client.NewBroker(bs.Client(), bs.URL, "")}, reg: &registry{}}
	ds := httptest.NewServer(d.handler())
	t.Cleanup(ds.Close)
	for _, f := range []wire.ThreadFilter{{Text: "x"}, {Group: "x"}, {NoReply: time.Hour}} {
		_, err := client.New(ds.Client(), ds.URL).FindThreads(context.Background(), f, "", 0)
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrUnsupported || !strings.Contains(we.Message, "broker is too old for threads --text") {
			t.Errorf("%+v: %v, want unsupported, too old", f, err)
		}
	}
}

func TestQueuedThroughTheDaemon(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	m, err := h.send("m1", "recv", "hello")
	if err != nil {
		t.Fatal(err)
	}
	<-h.claude.got
	if page, err := h.cl.QueuedThreads(ctx, "", "", 0); err != nil || len(page.Threads) != 0 {
		t.Fatalf("queued once delivered = %+v, %v, want none", page, err)
	}
	if err := h.bus.SetState(ctx, "m1", wire.StateUpdate{State: wire.StateQueued}); err != nil {
		t.Fatal(err)
	}
	page, err := h.cl.QueuedThreads(ctx, "recv", "", 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread || page.Threads[0].Queued.Recipient.ID != page.Threads[0].Last.To {
		t.Fatalf("queued = %+v, %v", page, err)
	}
}
