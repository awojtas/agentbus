package broker

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/wire"
)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func register(t *testing.T, s *Store, host, id, title string) wire.Session {
	t.Helper()
	sess, err := s.upsertSession(context.Background(), host, wire.Registration{
		ID: id, Title: title, Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeToken: "secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return sess
}

func code(t *testing.T, err error) wire.ErrorCode {
	t.Helper()
	var we *wire.Error
	if !errors.As(err, &we) {
		t.Fatalf("want a *wire.Error, got %v", err)
	}
	return we.Code
}

func send(t *testing.T, s *Store, from string, req wire.SendRequest) wire.Message {
	t.Helper()
	m, err := s.send(context.Background(), from, req)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestOpenMigratesAndReopens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "broker.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	register(t, s, "host1", "a", "alpha")
	var v int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != 2 {
		t.Fatalf("user_version = %d, %v", v, err)
	}
	var mode string
	if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, %v", mode, err)
	}
	s.Close()

	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Sessions(context.Background())
	if err != nil || len(got) != 1 || got[0].Title != "alpha" {
		t.Fatalf("after reopen: %v, %v", got, err)
	}
	if _, err := s.db.Exec("PRAGMA user_version = 99"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := Open(path); err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("opening a newer database: %v", err)
	}
}

func TestUpsertReplaces(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	if err := s.setStatus(ctx, "a", wire.StatusBusy); err != nil {
		t.Fatal(err)
	}
	_, err := s.upsertSession(ctx, "host1", wire.Registration{ID: "a", Title: "beta", Group: "g", Harness: wire.HarnessCodex})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := s.Sessions(ctx)
	if len(got) != 1 {
		t.Fatalf("sessions = %v", got)
	}
	g := got[0]
	if g.Title != "beta" || g.Group != "g" || g.Harness != wire.HarnessCodex || g.Status != wire.StatusIdle {
		t.Fatalf("not replaced: %+v", g)
	}
	if _, err := s.upsertSession(ctx, "host1", wire.Registration{ID: "b", Title: "x", Harness: "vim"}); code(t, err) != wire.ErrBadRequest {
		t.Fatal("unknown harness accepted")
	}
	if code(t, s.setStatus(ctx, "nope", wire.StatusIdle)) != wire.ErrNotFound {
		t.Fatal("unknown session accepted")
	}
}

func TestResolve(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a1", "alpha")
	register(t, s, "host1", "b1", "beta")
	register(t, s, "host2", "b4", "beta")
	register(t, s, "host2", "g4", "gamma")
	if err := s.endSession(ctx, "g4"); err != nil {
		t.Fatal(err)
	}

	if got, err := s.resolve(ctx, s.db, "alpha"); err != nil || got.ID != "a1" {
		t.Fatalf("title: %v, %v", got, err)
	}
	if got, err := s.resolve(ctx, s.db, "host2/beta"); err != nil || got.ID != "b4" {
		t.Fatalf("host/title: %v, %v", got, err)
	}
	_, err := s.resolve(ctx, s.db, "beta")
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrAmbiguous || len(we.Candidates) != 2 {
		t.Fatalf("ambiguous: %v", err)
	}
	if code(t, func() error { _, err := s.resolve(ctx, s.db, "gamma"); return err }()) != wire.ErrUnknownTo {
		t.Fatal("gone session resolved")
	}
	if code(t, func() error { _, err := s.resolve(ctx, s.db, "delta"); return err }()) != wire.ErrUnknownTo {
		t.Fatal("unknown title resolved")
	}
}

func TestSendAndReply(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")

	m := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if len(m.Thread) != 8 || m.To != "b" || m.ToHost != "host2" || m.FromTitle != "alpha" || m.State != wire.StateQueued || m.Kind != wire.KindMessage {
		t.Fatalf("sent: %+v", m)
	}
	r := send(t, s, "b", wire.SendRequest{ID: "m2", Thread: m.Thread, Text: "hello"})
	if r.Thread != m.Thread || r.To != "a" || r.ToHost != "host1" {
		t.Fatalf("reply: %+v", r)
	}

	register(t, s, "host1", "c", "gamma")
	if code(t, func() error {
		_, err := s.send(ctx, "c", wire.SendRequest{ID: "m3", Thread: m.Thread, Text: "x"})
		return err
	}()) != wire.ErrUnknownThread {
		t.Fatal("outsider replied on thread")
	}
	if code(t, func() error {
		_, err := s.send(ctx, "a", wire.SendRequest{ID: "m4", Thread: "ffffffff", Text: "x"})
		return err
	}()) != wire.ErrUnknownThread {
		t.Fatal("unknown thread accepted")
	}

	got, err := s.thread(ctx, m.Thread)
	if err != nil || len(got) != 2 || got[0].ID != "m1" || got[1].ID != "m2" {
		t.Fatalf("thread: %v, %v", got, err)
	}
}

func TestSendIdempotent(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host1", "b", "beta")
	m := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if err := s.setState(ctx, "m1", wire.StateDelivered, ""); err != nil {
		t.Fatal(err)
	}
	again := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if again.Thread != m.Thread || again.State != wire.StateDelivered {
		t.Fatalf("repeat: %+v", again)
	}
	if inbox, _ := s.inbox(ctx, "b", 0); len(inbox) != 1 {
		t.Fatalf("stored twice: %v", inbox)
	}
	if code(t, func() error {
		_, err := s.send(ctx, "b", wire.SendRequest{ID: "m1", To: "alpha", Text: "x"})
		return err
	}()) != wire.ErrBadRequest {
		t.Fatal("another sender reused an id")
	}
}

func TestSendRefusals(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host1", "b", "beta")
	cases := []struct {
		from string
		req  wire.SendRequest
		want wire.ErrorCode
	}{
		{"a", wire.SendRequest{ID: "1", To: "beta", Text: strings.Repeat("x", wire.MaxText+1)}, wire.ErrTooLarge},
		{"a", wire.SendRequest{ID: "2", To: "alpha", Text: "me"}, wire.ErrSelf},
		{"a", wire.SendRequest{ID: "3", To: "beta"}, wire.ErrBadRequest},
		{"a", wire.SendRequest{ID: "4", Text: "x"}, wire.ErrBadRequest},
		{"a", wire.SendRequest{ID: "5", To: "beta", Text: "x", Kind: "shout"}, wire.ErrBadRequest},
		{"z", wire.SendRequest{ID: "6", To: "beta", Text: "x"}, wire.ErrUnknownSender},
	}
	for _, c := range cases {
		_, err := s.send(ctx, c.from, c.req)
		if got := code(t, err); got != c.want {
			t.Errorf("%s: got %s, want %s", c.req.ID, got, c.want)
		}
	}
	if _, err := s.send(ctx, "a", wire.SendRequest{ID: "7", To: "beta", Text: strings.Repeat("x", wire.MaxText)}); err != nil {
		t.Fatalf("text at the limit: %v", err)
	}
}

func TestPendingAndInbox(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")
	register(t, s, "host2", "c", "gamma")
	send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "1"})
	send(t, s, "a", wire.SendRequest{ID: "m2", To: "gamma", Text: "2"})
	send(t, s, "a", wire.SendRequest{ID: "m3", To: "beta", Text: "3"})
	send(t, s, "b", wire.SendRequest{ID: "m4", To: "alpha", Text: "4"})
	if err := s.setState(ctx, "m3", wire.StateDelivered, ""); err != nil {
		t.Fatal(err)
	}

	p, err := s.pending(ctx, "host2")
	if err != nil || len(p) != 2 || p[0].ID != "m1" || p[1].ID != "m2" {
		t.Fatalf("pending: %v, %v", p, err)
	}

	in, err := s.inbox(ctx, "a", 0)
	if err != nil || len(in) != 4 || in[0].ID != "m4" || in[3].ID != "m1" {
		t.Fatalf("inbox: %v, %v", in, err)
	}
	if in, _ := s.inbox(ctx, "a", 2); len(in) != 2 || in[0].ID != "m4" {
		t.Fatalf("limited inbox: %v", in)
	}
	if in, _ := s.inbox(ctx, "c", 0); len(in) != 1 || in[0].ID != "m2" {
		t.Fatalf("gamma's inbox: %v", in)
	}
}

// A database from before sessions were peers keeps its sessions and messages.
func TestMigrateDropsParentAndUrgent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "broker.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	v1, err := migrations.ReadFile("migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{string(v1), "PRAGMA user_version = 1",
		`INSERT INTO sessions (id, host, title, harness, parent_id, status, last_seen) VALUES ('a', 'host1', 'alpha', 'claude', 'p', 'idle', 1)`,
		`INSERT INTO sessions (id, host, title, harness, status, last_seen) VALUES ('b', 'host1', 'beta', 'claude', 'idle', 1)`,
		`INSERT INTO threads (id, a, b, created) VALUES ('t1', 'a', 'b', 1)`,
		`INSERT INTO messages (id, thread, from_id, from_host, from_title, to_id, to_host, to_title, kind, urgent, text, state, sent, updated)
			VALUES ('m1', 't1', 'a', 'host1', 'alpha', 'b', 'host1', 'beta', 'message', 1, 'hello', 'delivered', 1, 1)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if got, err := s.resolve(ctx, s.db, "alpha"); err != nil || got.ID != "a" {
		t.Fatalf("after migrating, alpha = %+v, %v", got, err)
	}
	if m, err := s.message(ctx, "m1"); err != nil || m.Text != "hello" || m.State != wire.StateDelivered {
		t.Fatalf("after migrating, m1 = %+v, %v", m, err)
	}
	send(t, s, "b", wire.SendRequest{ID: "m2", Thread: "t1", Text: "hi back"})
}
