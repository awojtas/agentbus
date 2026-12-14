package client

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/awojtas/agentbus/local"
	"github.com/awojtas/agentbus/wire"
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

	if runtime.GOOS == "windows" {
		return // a missing AF_UNIX path's error on Windows is checked once local lands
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
