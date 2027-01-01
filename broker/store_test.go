package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// open is a new store whose history starts long before any time a test sets the clock to, so a
// report over the test's times isn't cut short at the store's creation.
func open(t *testing.T) *Store {
	t.Helper()
	return openAt(t, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
}

// openAt is a new store created at created.
func openAt(t *testing.T, created time.Time) *Store {
	t.Helper()
	was := now
	now = func() int64 { return created.UnixNano() }
	s, err := Open(filepath.Join(t.TempDir(), "broker.db"))
	now = was
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// register adds an idle session to host by syncing it alongside the host's live sessions.
func register(t *testing.T, s *Store, host, id, title string) {
	t.Helper()
	join(t, s, host, wire.Report{ID: id, Title: title})
}

// join adds r, idle, to host by syncing it alongside the host's live sessions.
func join(t *testing.T, s *Store, host string, r wire.Report) {
	t.Helper()
	r.Harness, r.Status = wire.HarnessClaude, wire.StatusIdle
	reports := []wire.Report{r}
	for _, sess := range listed(t, s) {
		if sess.Host == host && sess.ID != r.ID && sess.Status != wire.StatusGone {
			reports = append(reports, wire.Report{ID: sess.ID, Title: sess.Title, Group: sess.Group, Roles: sess.Roles,
				Harness: sess.Harness, Status: sess.Status})
		}
	}
	if err := s.syncHost(context.Background(), host, reports); err != nil {
		t.Fatal(err)
	}
}

func listed(t *testing.T, s *Store) map[string]wire.Session {
	t.Helper()
	all, err := s.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]wire.Session{}
	for _, sess := range all {
		out[sess.ID] = sess
	}
	return out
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
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	var v int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != len(files) {
		t.Fatalf("user_version = %d, %v; want %d", v, err, len(files))
	}
	// Inbox filters on from_id as well as to_id.
	var idx int
	if err := s.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = 'messages_from'`).Scan(&idx); err != nil || idx != 1 {
		t.Fatalf("messages_from index: %d, %v", idx, err)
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

func TestSyncHost(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	report := func(id, title string, st wire.SessionStatus) wire.Report {
		return wire.Report{ID: id, Title: title, Harness: wire.HarnessClaude, Status: st}
	}
	if err := s.syncHost(ctx, "host1", []wire.Report{report("a", "alpha", wire.StatusBusy), report("b", "beta", wire.StatusIdle)}); err != nil {
		t.Fatal(err)
	}
	if got := listed(t, s); len(got) != 2 || got["a"].Status != wire.StatusBusy || got["b"].Status != wire.StatusIdle {
		t.Fatalf("registered: %v", got)
	}

	// Waiting on a person goes with the report that says so, and with the session's end.
	waiting := report("a", "alpha", wire.StatusBusy)
	waiting.Waiting = true
	for _, c := range []struct {
		reports []wire.Report
		want    bool
	}{
		{[]wire.Report{waiting}, true},
		{nil, false},
		{[]wire.Report{waiting}, true},
		{[]wire.Report{report("a", "alpha", wire.StatusBusy)}, false},
	} {
		if err := s.syncHost(ctx, "host1", c.reports); err != nil {
			t.Fatal(err)
		}
		if a := listed(t, s)["a"]; a.Waiting != c.want {
			t.Fatalf("after %+v: %+v, want waiting %t", c.reports, a, c.want)
		}
	}

	// So does its purpose, which a list could not show on one line if it had more.
	working := report("a", "alpha", wire.StatusBusy)
	working.Purpose = "invoice export"
	if err := s.syncHost(ctx, "host1", []wire.Report{working}); err != nil {
		t.Fatal(err)
	}
	if a := listed(t, s)["a"]; a.Purpose != "invoice export" {
		t.Fatalf("purpose = %q", a.Purpose)
	}
	working.Purpose = "two\nlines"
	if err := s.syncHost(ctx, "host1", []wire.Report{working}); err == nil {
		t.Fatal("a purpose of two lines was taken")
	}

	// A later sync replaces a session's details, and a session it leaves out has ended.
	if err := s.syncHost(ctx, "host1", []wire.Report{{ID: "a", Title: "gamma", Group: "g", Harness: wire.HarnessCodex, Status: wire.StatusIdle}}); err != nil {
		t.Fatal(err)
	}
	got := listed(t, s)
	if a := got["a"]; a.Title != "gamma" || a.Purpose != "" || a.Group != "g" || a.Harness != wire.HarnessCodex || a.Status != wire.StatusIdle {
		t.Fatalf("not replaced: %+v", a)
	}
	if got["b"].Status != wire.StatusGone {
		t.Fatalf("left out but not gone: %+v", got["b"])
	}

	// A session reported by another host moves there, and the first host's sync no longer ends it.
	if err := s.syncHost(ctx, "host2", []wire.Report{report("a", "gamma", wire.StatusBusy)}); err != nil {
		t.Fatal(err)
	}
	if err := s.syncHost(ctx, "host1", nil); err != nil {
		t.Fatal(err)
	}
	if a := listed(t, s)["a"]; a.Host != "host2" || a.Status != wire.StatusBusy {
		t.Fatalf("not moved: %+v", a)
	}

	for name, c := range map[string]struct {
		host    string
		reports []wire.Report
	}{
		"no host":         {"", nil},
		"no id":           {"host1", []wire.Report{report("", "x", wire.StatusIdle)}},
		"no title":        {"host1", []wire.Report{report("c", "", wire.StatusIdle)}},
		"unknown harness": {"host1", []wire.Report{{ID: "c", Title: "x", Harness: "vim", Status: wire.StatusIdle}}},
		"reported gone":   {"host1", []wire.Report{report("c", "x", wire.StatusGone)}},
	} {
		if code(t, s.syncHost(ctx, c.host, c.reports)) != wire.ErrBadRequest {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, ok := listed(t, s)["c"]; ok {
		t.Fatal("a refused sync stored a session")
	}
}

func TestResolve(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	register(t, s, "host1", "a1", "alpha")
	register(t, s, "host1", "b1", "beta")
	register(t, s, "host2", "b4", "beta")
	register(t, s, "host2", "g4", "gamma")
	if err := s.syncHost(ctx, "host2", []wire.Report{{ID: "b4", Title: "beta", Harness: wire.HarnessClaude, Status: wire.StatusIdle}}); err != nil {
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

	got, err := s.inbox(ctx, "a", 0)
	if err != nil || len(got) != 2 || got[0].ID != "m2" || got[1].ID != "m1" || got[0].Thread != m.Thread || got[1].Thread != m.Thread {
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
	for _, c := range []struct{ table, column string }{{"sessions", "parent_id"}, {"messages", "urgent"}} {
		var n int
		if err := s.db.QueryRow(`SELECT count(*) FROM pragma_table_info(?) WHERE name = ?`, c.table, c.column).Scan(&n); err != nil || n != 0 {
			t.Errorf("%s.%s still there after migrating: %d, %v", c.table, c.column, n, err)
		}
	}
	if got, err := s.resolve(ctx, s.db, "alpha"); err != nil || got.ID != "a" {
		t.Fatalf("after migrating, alpha = %+v, %v", got, err)
	}
	if m, err := s.message(ctx, "m1"); err != nil || m.Text != "hello" || m.State != wire.StateDelivered {
		t.Fatalf("after migrating, m1 = %+v, %v", m, err)
	}
	// A thread from before threads were listed is listed by its newest message.
	if page, err := s.threads(ctx, wire.ThreadFilter{}, "", 0); err != nil || len(page.Threads) != 1 || page.Threads[0].Last.ID != "m1" {
		t.Fatalf("after migrating, threads = %+v, %v", page, err)
	}
	send(t, s, "b", wire.SendRequest{ID: "m2", Thread: "t1", Text: "hi back"})
}

func TestSendRefusesAFullQueue(t *testing.T) {
	s := open(t)
	s.SetLimits(Limits{SenderPerMinute: 1000, PairPerMinute: 1000, ThreadTurns: 1000})
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host1", "b", "beta")
	register(t, s, "host1", "c", "gamma")
	first := send(t, s, "a", wire.SendRequest{ID: "q0", To: "beta", Text: "x"})
	for i := 1; i < wire.MaxQueued; i++ {
		send(t, s, "a", wire.SendRequest{ID: fmt.Sprintf("q%d", i), To: "beta", Text: "x"})
	}

	full := func(req wire.SendRequest) error {
		_, err := s.send(ctx, "c", req)
		return err
	}
	if c := code(t, full(wire.SendRequest{ID: "over", To: "beta", Text: "x"})); c != wire.ErrQueueFull {
		t.Fatalf("send %d: %s", wire.MaxQueued+1, c)
	}
	// A reply counts toward the same queue.
	if _, err := s.send(ctx, "a", wire.SendRequest{ID: "over", Thread: first.Thread, Text: "x"}); err == nil || code(t, err) != wire.ErrQueueFull {
		t.Fatalf("reply to a full queue: %v", err)
	}
	// A repeated ID is the stored message, not a new one.
	if again := send(t, s, "a", wire.SendRequest{ID: "q0", To: "beta", Text: "x"}); again.ID != "q0" {
		t.Fatalf("repeat: %+v", again)
	}
	// Other recipients aren't affected.
	send(t, s, "a", wire.SendRequest{ID: "other", To: "gamma", Text: "x"})

	// Any result other than queued frees a place.
	if err := s.setState(ctx, "q0", wire.StateDelivered, ""); err != nil {
		t.Fatal(err)
	}
	send(t, s, "c", wire.SendRequest{ID: "after", To: "beta", Text: "x"})
	if c := code(t, full(wire.SendRequest{ID: "over2", To: "beta", Text: "x"})); c != wire.ErrQueueFull {
		t.Fatalf("send past the limit again: %s", c)
	}
}

// A reply whose other participant has no session row names the recipient, not the sender.
func TestReplyToAMissingSessionIsUnknownRecipient(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host1", "b", "beta")
	m := send(t, s, "a", wire.SendRequest{ID: "m1", To: "beta", Text: "hi"})
	if _, err := s.db.Exec(`DELETE FROM sessions WHERE id = 'b'`); err != nil {
		t.Fatal(err)
	}
	_, err := s.send(context.Background(), "a", wire.SendRequest{ID: "m2", Thread: m.Thread, Text: "again"})
	if got := code(t, err); got != wire.ErrUnknownTo {
		t.Fatalf("got %s, want %s", got, wire.ErrUnknownTo)
	}
}

// at sets the store's clock to t for the rest of the test.
func at(t *testing.T, when time.Time) {
	t.Helper()
	was := now
	now = func() int64 { return when.UnixNano() }
	t.Cleanup(func() { now = was })
}

func TestSendLimitsASendersRate(t *testing.T) {
	s := open(t)
	s.SetLimits(Limits{SenderPerMinute: 3})
	ctx := context.Background()
	for _, id := range []string{"a", "b", "c", "d"} {
		register(t, s, "host1", id, id+"-title")
	}
	start := time.Now()
	at(t, start)
	for i, to := range []string{"b-title", "c-title", "d-title"} {
		send(t, s, "a", wire.SendRequest{ID: fmt.Sprintf("r%d", i), To: to, Text: "x"})
	}
	_, err := s.send(ctx, "a", wire.SendRequest{ID: "over", To: "b-title", Text: "x"})
	if c := code(t, err); c != wire.ErrSenderRate {
		t.Fatalf("fourth send in a minute: %s", c)
	}
	if !strings.Contains(err.Error(), "try again in 60s") {
		t.Errorf("refusal doesn't say when to try again: %q", err)
	}
	// Another sender isn't affected.
	send(t, s, "b", wire.SendRequest{ID: "other", To: "c-title", Text: "x"})

	at(t, start.Add(time.Minute+time.Second))
	send(t, s, "a", wire.SendRequest{ID: "later", To: "b-title", Text: "x"})
}

func TestSendLimitsAPairsRateBothWays(t *testing.T) {
	s := open(t)
	s.SetLimits(Limits{PairPerMinute: 3})
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host1", "b", "beta")
	register(t, s, "host1", "c", "gamma")
	m := send(t, s, "a", wire.SendRequest{ID: "p1", To: "beta", Text: "x"})
	send(t, s, "b", wire.SendRequest{ID: "p2", Thread: m.Thread, Text: "x"})
	send(t, s, "b", wire.SendRequest{ID: "p3", To: "alpha", Text: "x"})
	_, err := s.send(ctx, "a", wire.SendRequest{ID: "over", Thread: m.Thread, Text: "x"})
	if c := code(t, err); c != wire.ErrPairRate {
		t.Fatalf("fourth message between a pair in a minute: %s", c)
	}
	if !strings.Contains(err.Error(), "beta") {
		t.Errorf("refusal doesn't name the other session: %q", err)
	}
	// Each of them can still message someone else.
	send(t, s, "a", wire.SendRequest{ID: "ac", To: "gamma", Text: "x"})
	send(t, s, "b", wire.SendRequest{ID: "bc", To: "gamma", Text: "x"})
}

func TestSendCapsAThreadsTurns(t *testing.T) {
	s := open(t)
	s.SetLimits(Limits{ThreadTurns: 4})
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host1", "b", "beta")
	m := send(t, s, "a", wire.SendRequest{ID: "t1", To: "beta", Text: "x"})
	send(t, s, "b", wire.SendRequest{ID: "t2", Thread: m.Thread, Text: "x"})
	send(t, s, "a", wire.SendRequest{ID: "t3", Thread: m.Thread, Text: "x"})
	send(t, s, "b", wire.SendRequest{ID: "t4", Thread: m.Thread, Text: "x"})
	for _, from := range []string{"a", "b"} {
		_, err := s.send(ctx, from, wire.SendRequest{ID: "over-" + from, Thread: m.Thread, Text: "x"})
		if c := code(t, err); c != wire.ErrThreadTurns {
			t.Fatalf("fifth message on a 4-turn thread from %s: %s", from, c)
		}
	}
	// A repeated ID is still the stored message.
	if again := send(t, s, "b", wire.SendRequest{ID: "t4", Thread: m.Thread, Text: "x"}); again.ID != "t4" {
		t.Fatalf("repeat: %+v", again)
	}
	send(t, s, "a", wire.SendRequest{ID: "fresh", To: "beta", Text: "x"})
}

func TestZeroLimitsTakeTheDefaults(t *testing.T) {
	if got := (Limits{}).resolve(); got != defaultLimits {
		t.Fatalf("zero limits = %+v, want %+v", got, defaultLimits)
	}
	if got := (Limits{ThreadTurns: 7}).resolve(); got.ThreadTurns != 7 || got.SenderPerMinute != defaultLimits.SenderPerMinute {
		t.Fatalf("one field set = %+v", got)
	}
}

func TestSendToARole(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	sync := func(host string, reports ...wire.Report) {
		t.Helper()
		if err := s.syncHost(ctx, host, reports); err != nil {
			t.Fatal(err)
		}
	}
	r := func(id, title, group string, roles ...string) wire.Report {
		return wire.Report{ID: id, Title: title, Group: group, Roles: roles, Harness: wire.HarnessClaude, Status: wire.StatusIdle}
	}
	sync("host1",
		r("me", "me", "agentbus", "engineer", "ci-engineer"),
		r("ci1", "agentbus-ci", "agentbus", "ci-engineer"),
		r("ci2", "spammy-ci", "spammy", "ci-engineer", "sre"),
		r("w1", "agentbus-writer", "agentbus", "technical-writer"))
	sync("host2", r("old", "old-writer", "spammy", "technical-writer"))
	sync("host2")

	if got := listed(t, s)["ci2"].Roles; len(got) != 2 || got[0] != "ci-engineer" || got[1] != "sre" {
		t.Fatalf("roles listed: %v", got)
	}

	// One live match gets the message, and the sender isn't its own match.
	m := send(t, s, "me", wire.SendRequest{ID: "m1", Role: "ci-engineer", Group: "agentbus", Text: "hi"})
	if m.To != "ci1" {
		t.Fatalf("role in group went to %s", m.To)
	}
	if m := send(t, s, "me", wire.SendRequest{ID: "m2", Role: "sre", Text: "hi"}); m.To != "ci2" {
		t.Fatalf("role went to %s", m.To)
	}

	// More than one gets one of them, saying how many it was picked from.
	if m := send(t, s, "w1", wire.SendRequest{ID: "m3", Role: "ci-engineer", Text: "hi"}); m.Picked != 3 {
		t.Fatalf("picked from %d, want 3", m.Picked)
	}
	if m.Picked != 0 {
		t.Fatalf("a single match says it was picked from %d", m.Picked)
	}

	for name, c := range map[string]struct {
		from string
		req  wire.SendRequest
		want wire.ErrorCode
	}{
		"only a gone session has it": {"me", wire.SendRequest{ID: "x1", Role: "technical-writer", Group: "spammy", Text: "x"}, wire.ErrUnknownTo},
		"nobody has it":              {"me", wire.SendRequest{ID: "x2", Role: "qa", Text: "x"}, wire.ErrUnknownTo},
		"only the sender has it":     {"me", wire.SendRequest{ID: "x3", Role: "engineer", Text: "x"}, wire.ErrUnknownTo},
		"role and to":                {"me", wire.SendRequest{ID: "x4", Role: "sre", To: "spammy-ci", Text: "x"}, wire.ErrBadRequest},
		"role and thread":            {"me", wire.SendRequest{ID: "x5", Role: "sre", Thread: m.Thread, Text: "x"}, wire.ErrBadRequest},
		"group without a role":       {"me", wire.SendRequest{ID: "x6", To: "spammy-ci", Group: "spammy", Text: "x"}, wire.ErrBadRequest},
	} {
		_, err := s.send(ctx, c.from, c.req)
		if got := code(t, err); got != c.want {
			t.Errorf("%s: got %s, want %s", name, got, c.want)
		}
	}
}

// TestSendToARolePrefersAHostThatReports holds that a workstation that stopped reporting comes last,
// though its sessions stay listed as they last were, and still gets the message when it's the only one.
func TestSendToARolePrefersAHostThatReports(t *testing.T) {
	ctx := context.Background()
	s := open(t)
	was, start := now, time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	at := start
	now = func() int64 { return at.UnixNano() }
	t.Cleanup(func() { now = was })
	sync := func(host, id string, st wire.SessionStatus, roles ...string) {
		t.Helper()
		if err := s.syncHost(ctx, host, []wire.Report{{ID: id, Title: id, Roles: roles, Harness: wire.HarnessClaude, Status: st}}); err != nil {
			t.Fatal(err)
		}
	}
	sync("laptop", "stale", wire.StatusIdle, "ci-engineer", "sre")
	sync("host1", "me", wire.StatusIdle)
	sync("host2", "fresh", wire.StatusBusy, "ci-engineer")

	// One late report isn't a workstation that's gone: idle first still holds.
	at = start.Add(unheardAfter)
	sync("host2", "fresh", wire.StatusBusy, "ci-engineer")
	if m := send(t, s, "me", wire.SendRequest{ID: "m1", Role: "ci-engineer", Text: "x"}); m.To != "stale" {
		t.Fatalf("a report late: went to %s, want the idle one", m.To)
	}
	if listed(t, s)["stale"].Unheard {
		t.Fatal("a report late: listed as unheard")
	}

	at = at.Add(time.Second)
	if m := send(t, s, "me", wire.SendRequest{ID: "m2", Role: "ci-engineer", Text: "x"}); m.To != "fresh" || m.Picked != 2 {
		t.Fatalf("went to %s, picked from %d; want fresh from 2", m.To, m.Picked)
	}
	if m := send(t, s, "me", wire.SendRequest{ID: "m3", Role: "sre", Text: "x"}); m.To != "stale" || m.State != wire.StateQueued {
		t.Fatalf("only a stale one has it: went to %s, %s; want stale, queued", m.To, m.State)
	}
	got := listed(t, s)
	if st := got["stale"]; !st.Unheard || st.Status != wire.StatusIdle || !st.LastSeen.Equal(start) {
		t.Fatalf("stale listed as %+v", st)
	}
	if got["fresh"].Unheard {
		t.Fatal("fresh listed as unheard")
	}

	// It reports again, then ends: ended says it all.
	sync("laptop", "stale", wire.StatusIdle, "ci-engineer")
	if listed(t, s)["stale"].Unheard {
		t.Fatal("still unheard after reporting")
	}
	if err := s.syncHost(ctx, "laptop", nil); err != nil {
		t.Fatal(err)
	}
	at = at.Add(time.Hour)
	if st := listed(t, s)["stale"]; st.Unheard || st.Status != wire.StatusGone {
		t.Fatalf("ended listed as %+v", st)
	}
}

// TestSendToARolePicksOne holds the rule a send by role picks by when more than one live session has
// the role: an idle one before a busy one, a busy one before one stopped on a person, then the one
// with the newest message sent or received, then the newest registration.
func TestSendToARolePicksOne(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		busy   []string
		waits  []string // busy, and stopped on a person
		recent []string // sent to in this order, so the last is the most recently active
		want   string
	}{
		"two idle, the newer message wins":          {recent: []string{"c2", "c1"}, want: "c1"},
		"the idle one, though the busy is newer":    {busy: []string{"c2"}, recent: []string{"c1", "c2"}, want: "c1"},
		"two busy, the newer message wins":          {busy: []string{"c1", "c2"}, recent: []string{"c2", "c1"}, want: "c1"},
		"the busy one, though the stopped is newer": {busy: []string{"c1"}, waits: []string{"c2"}, recent: []string{"c1", "c2"}, want: "c1"},
		"two stopped, the newer message wins":       {waits: []string{"c1", "c2"}, recent: []string{"c2", "c1"}, want: "c1"},
		"no messages, the newest registration":      {want: "c2"},
		"one with messages beats none":              {recent: []string{"c1"}, want: "c1"},
	} {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			r := func(id string) wire.Report {
				st := wire.StatusIdle
				if slices.Contains(c.busy, id) || slices.Contains(c.waits, id) {
					st = wire.StatusBusy
				}
				return wire.Report{ID: id, Title: "agentbus-ci-" + id, Group: "agentbus", Roles: []string{"ci-engineer"},
					Harness: wire.HarnessClaude, Status: st, Waiting: slices.Contains(c.waits, id)}
			}
			if err := s.syncHost(ctx, "host1", []wire.Report{
				{ID: "me", Title: "me", Group: "agentbus", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
				{ID: "other", Title: "other", Group: "agentbus", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
				r("c1"), r("c2"),
			}); err != nil {
				t.Fatal(err)
			}
			for i, to := range c.recent {
				send(t, s, "other", wire.SendRequest{ID: fmt.Sprint("r", i), To: "agentbus-ci-" + to, Text: "x"})
			}
			m := send(t, s, "me", wire.SendRequest{ID: "pick", Role: "ci-engineer", Group: "agentbus", Text: "hi"})
			if m.To != c.want || m.ToTitle != "agentbus-ci-"+c.want || m.Picked != 2 {
				t.Fatalf("went to %s (%s), picked from %d; want %s from 2", m.To, m.ToTitle, m.Picked, c.want)
			}
		})
	}

	// A muted session goes last, newer and idle as it is: a send to it would only be refused.
	s := open(t)
	if err := s.syncHost(ctx, "host1", []wire.Report{
		{ID: "me", Title: "me", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "c1", Title: "c1", Roles: []string{"ci-engineer"}, Harness: wire.HarnessClaude, Status: wire.StatusBusy},
		{ID: "c2", Title: "c2", Roles: []string{"ci-engineer"}, Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.mute(ctx, wire.Mute{Session: "host1/c2", Muted: true}); err != nil {
		t.Fatal(err)
	}
	if m := send(t, s, "me", wire.SendRequest{ID: "mu", Role: "ci-engineer", Text: "x"}); m.To != "c1" {
		t.Fatalf("went to %s, want the unmuted c1", m.To)
	}

	// One stopped on a person goes before a muted one and before one not heard from, and is picked when
	// it's the only one.
	s = open(t)
	was, at := now, time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	now = func() int64 { return at.UnixNano() }
	t.Cleanup(func() { now = was })
	if err := s.syncHost(ctx, "laptop", []wire.Report{
		{ID: "stale", Title: "stale", Roles: []string{"ci-engineer"}, Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	}); err != nil {
		t.Fatal(err)
	}
	at = at.Add(unheardAfter + time.Second)
	if err := s.syncHost(ctx, "host1", []wire.Report{
		{ID: "me", Title: "me", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "stopped", Title: "stopped", Roles: []string{"ci-engineer", "sre"}, Harness: wire.HarnessClaude, Status: wire.StatusBusy, Waiting: true},
		{ID: "muted", Title: "muted", Roles: []string{"ci-engineer"}, Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.mute(ctx, wire.Mute{Session: "host1/muted", Muted: true}); err != nil {
		t.Fatal(err)
	}
	if m := send(t, s, "me", wire.SendRequest{ID: "st", Role: "ci-engineer", Text: "x"}); m.To != "stopped" || m.Picked != 3 {
		t.Fatalf("went to %s, picked from %d; want the stopped one from 3", m.To, m.Picked)
	}
	if m := send(t, s, "me", wire.SendRequest{ID: "al", Role: "sre", Text: "x"}); m.To != "stopped" || m.Picked != 0 {
		t.Fatalf("went to %s, picked from %d; want the stopped one, alone", m.To, m.Picked)
	}

	// A title more than one live session has is still refused, not picked.
	s = open(t)
	register(t, s, "host1", "me", "me")
	register(t, s, "host1", "b1", "bob")
	register(t, s, "host2", "b2", "bob")
	if _, err := s.send(ctx, "me", wire.SendRequest{ID: "t", To: "bob", Text: "x"}); code(t, err) != wire.ErrAmbiguous {
		t.Fatalf("an ambiguous title: %v", err)
	}
}

func TestSyncHostBoundsRoles(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	report := func(roles ...string) []wire.Report {
		return []wire.Report{{ID: "a", Title: "a", Roles: roles, Harness: wire.HarnessClaude, Status: wire.StatusIdle}}
	}
	many := make([]string, wire.MaxRoles+1)
	for i := range many {
		many[i] = fmt.Sprint("r", i)
	}
	for name, roles := range map[string][]string{
		"empty role":     {""},
		"long role":      {strings.Repeat("r", wire.MaxName+1)},
		"too many roles": many,
	} {
		if code(t, s.syncHost(ctx, "host1", report(roles...))) != wire.ErrBadRequest {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := s.syncHost(ctx, "host1", report(many[:wire.MaxRoles]...)); err != nil {
		t.Fatalf("roles at the limit: %v", err)
	}
}

// restart ends the session old on host and registers next with the same title, as a restart or a
// Claude Code /clear does.
func restart(t *testing.T, s *Store, host, old, next string) {
	t.Helper()
	all := listed(t, s)
	reports := []wire.Report{{ID: next, Title: all[old].Title, Harness: wire.HarnessClaude, Status: wire.StatusIdle}}
	for _, sess := range all {
		if sess.Host == host && sess.ID != old && sess.Status != wire.StatusGone {
			reports = append(reports, wire.Report{ID: sess.ID, Title: sess.Title, Harness: sess.Harness, Status: sess.Status})
		}
	}
	if err := s.syncHost(context.Background(), host, reports); err != nil {
		t.Fatal(err)
	}
}
