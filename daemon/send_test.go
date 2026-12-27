package daemon

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// shortSendRetry shortens how long a send is retried for, and how long it waits in all, for a
// test of a broker that stays away.
func shortSendRetry(t *testing.T, retryFor, deadline time.Duration) {
	oldFor, oldDeadline, oldBackoff := sendRetryFor, sendDeadline, sendBackoff
	sendRetryFor, sendDeadline, sendBackoff = retryFor, deadline, 20*time.Millisecond
	t.Cleanup(func() { sendRetryFor, sendDeadline, sendBackoff = oldFor, oldDeadline, oldBackoff })
}

// hangUp drops the connection without answering, as a restarting broker's host does.
func hangUp(t *testing.T, w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	conn.Close()
}

// sends is a front that counts the sends reaching the broker and hands each, with its count, to
// serve.
func sends(count *atomic.Int32, serve func(n int32, w http.ResponseWriter, r *http.Request, next http.Handler)) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/send" {
				next.ServeHTTP(w, r)
				return
			}
			serve(count.Add(1), w, r, next)
		})
	}
}

// threadOf is thread id's messages at the broker.
func (h *harness) threadOf(t *testing.T, id string) []wire.Message {
	t.Helper()
	v, _, err := h.bus.Thread(context.Background(), id, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	return v.Messages
}

func TestSendGoesThroughOnceTheBrokerIsBack(t *testing.T) {
	var count atomic.Int32
	var up atomic.Bool
	h := startFronted(t, nil, sends(&count, func(_ int32, w http.ResponseWriter, r *http.Request, next http.Handler) {
		if !up.Load() {
			hangUp(t, w)
			return
		}
		next.ServeHTTP(w, r)
	}))
	time.AfterFunc(600*time.Millisecond, func() { up.Store(true) })

	m, err := h.send("m1", "recv", "hi")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}
	if n := count.Load(); n < 2 {
		t.Errorf("the broker saw %d sends, want the first refused one retried", n)
	}
	if msgs := h.threadOf(t, m.Thread); len(msgs) != 1 {
		t.Errorf("thread holds %d messages, want 1", len(msgs))
	}
	<-h.claude.got
	select {
	case <-h.claude.got:
		t.Error("the recipient got the message twice")
	case <-time.After(300 * time.Millisecond):
	}
}

func TestSendTheBrokerTookButDidntAnswerIsNotDuplicated(t *testing.T) {
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(n int32, w http.ResponseWriter, r *http.Request, next http.Handler) {
		if n == 1 {
			next.ServeHTTP(httptest.NewRecorder(), r)
			hangUp(t, w)
			return
		}
		next.ServeHTTP(w, r)
	}))

	// No ID: the daemon gives the send one, and must reuse it on the retry.
	m, err := h.cl.Send(context.Background(), wire.SendRequest{From: wire.Identity{idVar: "s1"}, To: "recv", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if m.Thread == "" || m.ID == "" {
		t.Fatalf("send = %+v, want its thread and ID", m)
	}
	if n := count.Load(); n != 2 {
		t.Errorf("the broker saw %d sends, want 2", n)
	}
	if msgs := h.threadOf(t, m.Thread); len(msgs) != 1 {
		t.Errorf("thread holds %d messages, want 1", len(msgs))
	}
}

func TestSendToABrokerThatStaysDownFailsInTime(t *testing.T) {
	shortSendRetry(t, 300*time.Millisecond, 5*time.Second)
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
		// Something in front of the broker answering for it while it's away.
		http.Error(w, "<html>503 Service Unavailable</html>", http.StatusServiceUnavailable)
	}))

	began := time.Now()
	_, err := h.send("m1", "recv", "hi")
	took := time.Since(began)
	if err == nil {
		t.Fatal("send succeeded with the broker away")
	}
	for _, want := range []string{"nothing was sent", "send it again in a few minutes"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	if n := count.Load(); n < 2 {
		t.Errorf("the broker saw %d sends, want retries", n)
	}
	if took > 2*time.Second {
		t.Errorf("send took %s, want it to give up after about 300ms", took)
	}
}

// A proxy whose upstream stops after taking the request answers 502, as it does when it can't connect.
func TestSendAProxyPassedOnButAnswered502SaysItMayHaveGone(t *testing.T) {
	shortSendRetry(t, 300*time.Millisecond, 5*time.Second)
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(_ int32, w http.ResponseWriter, r *http.Request, next http.Handler) {
		next.ServeHTTP(httptest.NewRecorder(), r)
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
	}))

	// No ID: the sender can learn the one the daemon gave it only from the error.
	_, err := h.cl.Send(context.Background(), wire.SendRequest{From: wire.Identity{idVar: "s1"}, To: "recv", Text: "hi"})
	page, terr := h.bus.Threads(context.Background(), "", "", 0)
	if terr != nil || len(page.Threads) != 1 || page.Threads[0].Messages != 1 {
		t.Fatalf("the broker holds %+v, %v; want the one message", page.Threads, terr)
	}
	id := page.Threads[0].Last.ID
	if err == nil || strings.Contains(err.Error(), "nothing was sent") || !strings.Contains(err.Error(), "message "+id+" may have been sent") ||
		!strings.Contains(err.Error(), "`agentbus withdraw "+id+"`") {
		t.Fatalf("send = %v, want one saying message %s may have been sent and how to withdraw it", err, id)
	}
}

func TestSendThatOutlastsTheDeadlineSaysItMayHaveGone(t *testing.T) {
	shortSendRetry(t, 5*time.Second, 300*time.Millisecond)
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(_ int32, _ http.ResponseWriter, r *http.Request, _ http.Handler) {
		// The server notices the daemon hang up only once the body is read.
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))

	_, err := h.send("m1", "recv", "hi")
	if err == nil || !strings.Contains(err.Error(), "may have been sent") {
		t.Fatalf("send = %v, want one saying it may have been sent", err)
	}
}

func TestSendCutOffBeforeReachingTheBrokerSaysNothingWasSent(t *testing.T) {
	shortSendRetry(t, 5*time.Second, 300*time.Millisecond)
	// The deadline must fall in a wait between attempts: one that cuts an attempt off can't know
	// whether it reached the broker, and rightly says it may have been sent.
	sendBackoff = time.Second
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(_ int32, w http.ResponseWriter, _ *http.Request, _ http.Handler) {
		http.Error(w, "<html>503 Service Unavailable</html>", http.StatusServiceUnavailable)
	}))

	_, err := h.send("m1", "recv", "hi")
	if err == nil || !strings.Contains(err.Error(), "nothing was sent") {
		t.Fatalf("send = %v, want one saying nothing was sent", err)
	}
}

func TestSendRefusalIsNotRetried(t *testing.T) {
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(_ int32, w http.ResponseWriter, r *http.Request, next http.Handler) {
		next.ServeHTTP(w, r)
	}))

	_, err := h.send("m1", "nobody", "hi")
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrUnknownTo {
		t.Fatalf("send = %v, want unknown_recipient", err)
	}
	if n := count.Load(); n != 1 {
		t.Errorf("the broker saw %d sends, want 1", n)
	}
}

func TestSendTheBrokerMayHaveTakenSaysSoWhenItGivesUp(t *testing.T) {
	shortSendRetry(t, 300*time.Millisecond, 5*time.Second)
	var count atomic.Int32
	h := startFronted(t, nil, sends(&count, func(_ int32, w http.ResponseWriter, r *http.Request, _ http.Handler) {
		io.Copy(io.Discard, r.Body)
		hangUp(t, w)
	}))

	_, err := h.send("m1", "recv", "hi")
	if err == nil || !strings.Contains(err.Error(), "may have been sent") || strings.Contains(err.Error(), "nothing was sent") {
		t.Fatalf("send = %v, want one saying it may have been sent", err)
	}
}

func TestUnreachedTellsANeverMadeConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	_, err = http.Get("http://" + addr)
	if err == nil || !unreached(err) {
		t.Errorf("unreached(%v) = false, want true for a refused connection", err)
	}
	if unreached(&wire.Error{Code: wire.ErrInternal, Message: "internal error"}) {
		t.Error("unreached is true for the broker's own internal error")
	}
	for status, want := range map[int]bool{
		http.StatusRequestEntityTooLarge: true,
		http.StatusServiceUnavailable:    true,
		http.StatusInternalServerError:   false,
		http.StatusBadGateway:            false,
		http.StatusGatewayTimeout:        false,
	} {
		if got := unreached(&wire.Error{Status: status, Message: http.StatusText(status)}); got != want {
			t.Errorf("unreached is %v for a proxy's %d, want %v", got, status, want)
		}
	}
}
