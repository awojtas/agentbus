package client

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

func TestRequestsCarryProtocolAndDecode(t *testing.T) {
	var gotHeader, gotID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get(wire.ProtocolHeader)
		switch r.URL.Path {
		case "/v1/unregister":
			var body struct{ ID string }
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotID = body.ID
			w.WriteHeader(http.StatusNoContent)
		case "/v1/sessions":
			_ = json.NewEncoder(w).Encode([]wire.Session{{ID: "a", Host: "h", Title: "t"}})
		}
	}))
	defer srv.Close()
	c := New(srv.Client(), srv.URL+"/")

	ss, err := c.Sessions(context.Background())
	if err != nil || len(ss) != 1 || ss[0].Title != "t" {
		t.Fatalf("Sessions = %v, %v", ss, err)
	}
	if gotHeader != wire.ProtocolVersion {
		t.Errorf("header = %q, want %q", gotHeader, wire.ProtocolVersion)
	}
	if err := c.Unregister(context.Background(), "s1"); err != nil || gotID != "s1" {
		t.Fatalf("Unregister: id %q, err %v", gotID, err)
	}
}

func TestErrorBodies(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/send" {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrAmbiguous, Message: "two bobs",
				Candidates: []wire.Session{{Host: "a", Title: "bob"}, {Host: "b", Title: "bob"}}})
			return
		}
		http.Error(w, "upstream broke", http.StatusBadGateway)
	}))
	defer srv.Close()
	c := New(srv.Client(), srv.URL)

	_, err := c.Send(context.Background(), wire.SendRequest{To: "bob"})
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrAmbiguous || len(we.Candidates) != 2 {
		t.Fatalf("Send error = %#v", err)
	}
	_, err = c.Config(context.Background())
	if !errors.As(err, &we) || we.Message != "upstream broke" {
		t.Fatalf("Config error = %#v", err)
	}
}

func TestNotRunning(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	_, err = New(&http.Client{}, "http://"+addr).Config(context.Background())
	if !errors.Is(err, ErrNotRunning) {
		t.Fatalf("refused: err = %v, want ErrNotRunning", err)
	}

	sock := filepath.Join(t.TempDir(), "missing.sock")
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}}
	_, err = New(hc, "http://agentbus").Config(context.Background())
	if !errors.Is(err, ErrNotRunning) {
		t.Fatalf("missing socket: err = %v, want ErrNotRunning", err)
	}
}

func TestIdentity(t *testing.T) {
	env := []string{"A=1", "B=", "C=x=y", "A=2", "UNUSED=z"}
	got := Identity([]string{"A", "B", "C", "D"}, env)
	want := wire.Identity{"A": "2", "C": "x=y"}
	if len(got) != len(want) || got["A"] != "2" || got["C"] != "x=y" {
		t.Fatalf("Identity = %v, want %v", got, want)
	}
}

// A host registers through local.Client and checks client.ErrNotRunning (docs/embedding.md), so a
// daemon that isn't there must match that one sentinel whichever package reported it.
func TestNotRunningFromLocal(t *testing.T) {
	_, _, err := local.Client(filepath.Join(t.TempDir(), "absent"))
	if !errors.Is(err, ErrNotRunning) {
		t.Fatalf("local.Client: err = %v, want client.ErrNotRunning", err)
	}
	if ErrNotRunning != local.ErrNotRunning {
		t.Fatal("client.ErrNotRunning and local.ErrNotRunning are different values")
	}
}

// A server from before failed ignores the parameter and lists every thread by its newest message,
// which isn't the list asked for.
func TestFailedThreadsRefusesAServerThatIgnoresIt(t *testing.T) {
	var query string
	last := wire.StateDelivered
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.RawQuery
		_ = json.NewEncoder(w).Encode(wire.ThreadPage{Threads: []wire.Thread{{ID: "t1", Last: wire.Message{ID: "m1", State: last}}}})
	}))
	defer srv.Close()
	ctx := context.Background()
	for name, threads := range map[string]func() (wire.ThreadPage, error){
		"daemon": func() (wire.ThreadPage, error) {
			return New(srv.Client(), srv.URL).FailedThreads(ctx, "bob", "7", time.Hour, 5)
		},
		"broker": func() (wire.ThreadPage, error) {
			return NewBroker(srv.Client(), srv.URL, "").FailedThreads(ctx, "bob", "7", time.Hour, 5)
		},
	} {
		last = wire.StateDelivered
		_, err := threads()
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrUnsupported || !strings.Contains(we.Message, "too old") {
			t.Errorf("%s: a page that isn't failed messages: %v, want unsupported, too old", name, err)
		}
		if query != "before=7&failed=1h0m0s&limit=5&session=bob" {
			t.Errorf("%s: query = %q", name, query)
		}
		last = wire.StateFailed
		if page, err := threads(); err != nil || len(page.Threads) != 1 {
			t.Errorf("%s: failed = %+v, %v", name, page, err)
		}
	}
}

func TestFindThreadsSendsItsFilter(t *testing.T) {
	var query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.RawQuery
		_ = json.NewEncoder(w).Encode(wire.ThreadPage{Threads: []wire.Thread{{ID: "t1"}}})
	}))
	defer srv.Close()
	f := wire.ThreadFilter{Session: "bob", Text: "50% & up", Group: "g", NoReply: time.Hour}
	page, err := New(srv.Client(), srv.URL).FindThreads(context.Background(), f, "7", 5)
	if err != nil || len(page.Threads) != 1 || query != "before=7&group=g&limit=5&noReply=1h0m0s&session=bob&text=50%25+%26+up" {
		t.Errorf("found %+v, %v with query %q", page, err, query)
	}
	if _, err := New(srv.Client(), srv.URL).FindThreads(context.Background(), wire.ThreadFilter{}, "", 0); err != nil || query != "" {
		t.Errorf("no filter: %v with query %q, want none", err, query)
	}
}

// A server from before queued ignores the parameter, and its entries say nothing of what they wait
// for, even when a thread's newest message happens to be queued.
func TestQueuedThreadsRefusesAServerThatIgnoresIt(t *testing.T) {
	var query string
	th := wire.Thread{ID: "t1", Last: wire.Message{ID: "m1", State: wire.StateQueued}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.RawQuery
		_ = json.NewEncoder(w).Encode(wire.ThreadPage{Threads: []wire.Thread{th}})
	}))
	defer srv.Close()
	ctx := context.Background()
	for name, cl := range map[string]interface {
		QueuedThreads(ctx context.Context, session, before string, limit int) (wire.ThreadPage, error)
	}{"daemon": New(srv.Client(), srv.URL), "broker": NewBroker(srv.Client(), srv.URL, "")} {
		th.Queued = nil
		_, err := cl.QueuedThreads(ctx, "bob", "7", 5)
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrUnsupported || !strings.Contains(we.Message, "the "+name+" is too old for threads --queued") {
			t.Errorf("%s: entries without queued: %v, want unsupported, too old", name, err)
		}
		if query != "before=7&limit=5&queued=true&session=bob" {
			t.Errorf("%s: query = %q", name, query)
		}
		th.Queued = &wire.Queued{AgeSeconds: 1}
		if page, err := cl.QueuedThreads(ctx, "", "", 0); err != nil || len(page.Threads) != 1 {
			t.Errorf("%s: queued = %+v, %v", name, page, err)
		}
	}
}
