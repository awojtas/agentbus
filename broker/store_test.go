package broker

import (
	"context"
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

func register(t *testing.T, s *Store, host, id, title, parent string) wire.Session {
	t.Helper()
	sess, err := s.UpsertSession(context.Background(), host, wire.Registration{
		ID: id, Title: title, Harness: wire.HarnessClaude, ParentID: parent,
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
	m, err := s.Send(context.Background(), from, req)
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
	register(t, s, "host1", "a", "alpha", "")
	var v int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != 1 {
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
	register(t, s, "host1", "a", "alpha", "")
	if err := s.SetStatus(ctx, "a", wire.StatusBusy); err != nil {
		t.Fatal(err)
	}
	_, err := s.UpsertSession(ctx, "host1", wire.Registration{ID: "a", Title: "beta", Group: "g", Harness: wire.HarnessCodex, ParentID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := s.Sessions(ctx)
	if len(got) != 1 {
		t.Fatalf("sessions = %v", got)
	}
	g := got[0]
	if g.Title != "beta" || g.Group != "g" || g.Harness != wire.HarnessCodex || g.ParentID != "p" || g.Status != wire.StatusIdle {
		t.Fatalf("not replaced: %+v", g)
	}
	if _, err := s.UpsertSession(ctx, "host1", wire.Registration{ID: "b", Title: "x", Harness: "vim"}); code(t, err) != wire.ErrBadRequest {
		t.Fatal("unknown harness accepted")
	}
	if code(t, s.SetStatus(ctx, "nope", wire.StatusIdle)) != wire.ErrNotFound {
		t.Fatal("unknown session accepted")
	}
}

func TestResolve(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a1", "alpha", "")
	register(t, s, "host1", "b1", "beta", "")
	register(t, s, "host2", "b4", "beta", "")
	register(t, s, "host2", "g4", "gamma", "")
	if err := s.EndSession(ctx, "g4"); err != nil {
		t.Fatal(err)
	}

	if got, err := s.Resolve(ctx, "alpha"); err != nil || got.ID != "a1" {
		t.Fatalf("title: %v, %v", got, err)
	}
	if got, err := s.Resolve(ctx, "host2/beta"); err != nil || got.ID != "b4" {
		t.Fatalf("host/title: %v, %v", got, err)
	}
	_, err := s.Resolve(ctx, "beta")
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrAmbiguous || len(we.Candidates) != 2 {
		t.Fatalf("ambiguous: %v", err)
	}
	if code(t, func() error { _, err := s.Resolve(ctx, "gamma"); return err }()) != wire.ErrUnknownTo {
		t.Fatal("gone session resolved")
	}
	if code(t, func() error { _, err := s.Resolve(ctx, "delta"); return err }()) != wire.ErrUnknownTo {
		t.Fatal("unknown title resolved")
	}
}

func TestSendAndReply(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha", "")
	register(t, s, "host2", "b", "beta", "")

	m := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if len(m.Thread) != 8 || m.To != "b" || m.ToHost != "host2" || m.FromTitle != "alpha" || m.State != wire.StateQueued || m.Kind != wire.KindMessage {
		t.Fatalf("sent: %+v", m)
	}
	r := send(t, s, "b", wire.SendRequest{ID: "m2", Thread: m.Thread, Text: "hello"})
	if r.Thread != m.Thread || r.To != "a" || r.ToHost != "host1" {
		t.Fatalf("reply: %+v", r)
	}

	register(t, s, "host1", "c", "gamma", "")
	if code(t, func() error {
		_, err := s.Send(ctx, "c", wire.SendRequest{ID: "m3", Thread: m.Thread, Text: "x"})
		return err
	}()) != wire.ErrUnknownThread {
		t.Fatal("outsider replied on thread")
	}
	if code(t, func() error {
		_, err := s.Send(ctx, "a", wire.SendRequest{ID: "m4", Thread: "ffffffff", Text: "x"})
		return err
	}()) != wire.ErrUnknownThread {
		t.Fatal("unknown thread accepted")
	}

	got, err := s.Thread(ctx, m.Thread)
	if err != nil || len(got) != 2 || got[0].ID != "m1" || got[1].ID != "m2" {
		t.Fatalf("thread: %v, %v", got, err)
	}
}

func TestSendIdempotent(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha", "")
	register(t, s, "host1", "b", "beta", "")
	m := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if err := s.SetState(ctx, "m1", wire.StateDelivered, ""); err != nil {
		t.Fatal(err)
	}
	again := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if again.Thread != m.Thread || again.State != wire.StateDelivered {
		t.Fatalf("repeat: %+v", again)
	}
	if inbox, _ := s.Inbox(ctx, "b", 0); len(inbox) != 1 {
		t.Fatalf("stored twice: %v", inbox)
	}
	if code(t, func() error {
		_, err := s.Send(ctx, "b", wire.SendRequest{ID: "m1", To: "alpha", Text: "x"})
		return err
	}()) != wire.ErrBadRequest {
		t.Fatal("another sender reused an id")
	}
}

func TestSendRefusals(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha", "")
	register(t, s, "host1", "b", "beta", "")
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
		_, err := s.Send(ctx, c.from, c.req)
		if got := code(t, err); got != c.want {
			t.Errorf("%s: got %s, want %s", c.req.ID, got, c.want)
		}
	}
	if _, err := s.Send(ctx, "a", wire.SendRequest{ID: "7", To: "beta", Text: strings.Repeat("x", wire.MaxText)}); err != nil {
		t.Fatalf("text at the limit: %v", err)
	}
}

func TestPendingAndInbox(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha", "")
	register(t, s, "host2", "b", "beta", "")
	register(t, s, "host2", "c", "gamma", "")
	send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "1"})
	send(t, s, "a", wire.SendRequest{ID: "m2", To: "gamma", Text: "2"})
	send(t, s, "a", wire.SendRequest{ID: "m3", To: "beta", Text: "3"})
	send(t, s, "b", wire.SendRequest{ID: "m4", To: "alpha", Text: "4"})
	if err := s.SetState(ctx, "m3", wire.StateDelivered, ""); err != nil {
		t.Fatal(err)
	}

	p, err := s.Pending(ctx, "host2")
	if err != nil || len(p) != 2 || p[0].ID != "m1" || p[1].ID != "m2" {
		t.Fatalf("pending: %v, %v", p, err)
	}

	in, err := s.Inbox(ctx, "a", 0)
	if err != nil || len(in) != 4 || in[0].ID != "m4" || in[3].ID != "m1" {
		t.Fatalf("inbox: %v, %v", in, err)
	}
	if in, _ := s.Inbox(ctx, "a", 2); len(in) != 2 || in[0].ID != "m4" {
		t.Fatalf("limited inbox: %v", in)
	}
	if in, _ := s.Inbox(ctx, "c", 0); len(in) != 1 || in[0].ID != "m2" {
		t.Fatalf("gamma's inbox: %v", in)
	}
}

func TestChildren(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "p", "parent", "")
	register(t, s, "host1", "k1", "kid1", "p")
	register(t, s, "host1", "k2", "kid2", "p")
	register(t, s, "host1", "x", "other", "")
	send(t, s, "k1", wire.SendRequest{ID: "c1", To: "parent", Kind: wire.KindCompletion, Text: "done 1"})
	send(t, s, "k1", wire.SendRequest{ID: "g1", To: "parent", Kind: wire.KindProgress, Text: "step 1"})
	send(t, s, "k1", wire.SendRequest{ID: "c2", To: "parent", Kind: wire.KindCompletion, Text: "done 2"})
	send(t, s, "k1", wire.SendRequest{ID: "g2", To: "parent", Kind: wire.KindProgress, Text: "step 2"})

	kids, err := s.Children(ctx, "p")
	if err != nil || len(kids) != 2 {
		t.Fatalf("children: %v, %v", kids, err)
	}
	k1, k2 := kids[0], kids[1]
	if k1.Session.ID != "k1" || k1.LastCompletion == nil || k1.LastCompletion.ID != "c2" || k1.LatestProgress == nil || k1.LatestProgress.ID != "g2" {
		t.Fatalf("kid1: %+v", k1)
	}
	if k2.Session.ID != "k2" || k2.LastCompletion != nil || k2.LatestProgress != nil {
		t.Fatalf("kid2: %+v", k2)
	}
}

func TestReportsGoToTheParent(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "p", "parent", "")
	register(t, s, "host2", "k", "kid", "p")

	done := send(t, s, "k", wire.SendRequest{ID: "c1", Kind: wire.KindCompletion, Urgent: true, Text: "Done (ok): built it"})
	if done.To != "p" || done.State != wire.StateQueued {
		t.Fatalf("completion = %+v, want queued to the parent", done)
	}
	quiet := send(t, s, "k", wire.SendRequest{ID: "g1", Kind: wire.KindProgress, Text: "still going"})
	if quiet.Thread != done.Thread || quiet.State != wire.StateRecorded {
		t.Fatalf("progress = %+v, want recorded on the same thread", quiet)
	}
	ask := send(t, s, "k", wire.SendRequest{ID: "g2", Kind: wire.KindProgress, Urgent: true, Text: "NEED: which repo?"})
	if ask.Thread != done.Thread || ask.State != wire.StateQueued {
		t.Fatalf("urgent progress = %+v, want queued on the same thread", ask)
	}
	pending, err := s.Pending(ctx, "host1")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, m := range pending {
		ids = append(ids, m.ID)
	}
	if strings.Join(ids, ",") != "c1,g2" {
		t.Fatalf("pending = %v, want the completion and the urgent progress only", ids)
	}
	// The parent answers on the same thread.
	if reply := send(t, s, "p", wire.SendRequest{ID: "r1", Thread: done.Thread, Text: "use homelab"}); reply.To != "k" {
		t.Fatalf("reply went to %s", reply.To)
	}
}

func TestReportRefusals(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "orphan", "orphan", "")
	register(t, s, "host1", "p", "parent", "")
	register(t, s, "host1", "k", "kid", "p")
	register(t, s, "host1", "loop", "loop", "loop")

	if _, err := s.Send(ctx, "orphan", wire.SendRequest{ID: "a", Kind: wire.KindCompletion, Text: "x"}); code(t, err) != wire.ErrBadRequest {
		t.Errorf("no parent: %v", err)
	}
	if _, err := s.Send(ctx, "loop", wire.SendRequest{ID: "b", Kind: wire.KindCompletion, Text: "x"}); code(t, err) != wire.ErrSelf {
		t.Errorf("own parent: %v", err)
	}
	if _, err := s.Send(ctx, "k", wire.SendRequest{ID: "c", Kind: wire.KindMessage, Text: "x"}); code(t, err) != wire.ErrBadRequest {
		t.Errorf("a plain message with no recipient: %v", err)
	}
	if err := s.EndSession(ctx, "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, "k", wire.SendRequest{ID: "d", Kind: wire.KindCompletion, Text: "x"}); code(t, err) != wire.ErrUnknownTo {
		t.Errorf("parent ended: %v", err)
	}
}
