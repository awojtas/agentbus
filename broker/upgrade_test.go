package broker

import (
	"context"
	"database/sql"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// v015Day is the 09:00 UTC that testdata/v0.15.0/rows.sql's day starts at.
var v015Day = time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)

// openV015 is a database as a relay running v0.15.0 left it, opened by this build. The schema is a
// copy of v0.15.0's migrations rather than today's, which a later fix could change.
func openV015(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "broker.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"001_init.sql", "002_drop_parent_and_urgent.sql", "rows.sql"} {
		body, err := os.ReadFile(filepath.Join("testdata", "v0.15.0", f))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(body)); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
	}
	if _, err := db.Exec("PRAGMA user_version = 2"); err != nil {
		t.Fatal(err)
	}
	db.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatalf("opening v0.15.0's database: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func messageIDs(ms []wire.Message) []string {
	ids := make([]string, len(ms))
	for i, m := range ms {
		ids[i] = m.ID
	}
	return ids
}

func TestV015DatabaseMigrates(t *testing.T) {
	s := openV015(t)
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	var v int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != len(files) {
		t.Fatalf("user_version = %d, %v; want %d", v, err, len(files))
	}

	got := listed(t, s)
	want := map[string]wire.SessionStatus{"a": wire.StatusIdle, "b": wire.StatusBusy, "c": wire.StatusIdle, "d": wire.StatusGone, "e": wire.StatusGone}
	if len(got) != len(want) {
		t.Fatalf("sessions = %v", got)
	}
	for id, st := range want {
		sess := got[id]
		if sess.Status != st || len(sess.Roles) != 0 || sess.Muted {
			t.Errorf("session %s = %+v; want %s with no roles, unmuted", id, sess, st)
		}
	}
	if got["c"].Host != "mac01" || got["c"].Group != "agentbus" || got["c"].Harness != wire.HarnessOpenCode {
		t.Errorf("gamma = %+v", got["c"])
	}
}

func TestV015ThreadsListAndRead(t *testing.T) {
	s := openV015(t)
	ctx := context.Background()

	// Newest activity first, by the last that 006 filled in from each thread's messages.
	page, err := s.threads(ctx, wire.ThreadFilter{}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, th := range page.Threads {
		order = append(order, th.ID)
	}
	if want := []string{"0000000e", "0000000d", "0000000c", "0000000b", "0000000a"}; !slices.Equal(order, want) {
		t.Fatalf("threads = %v; want %v", order, want)
	}
	answered := page.Threads[4]
	if answered.Messages != 2 || answered.Last.ID != "m2" || answered.A.Title != "alpha" || answered.B.Host != "mac01" ||
		!answered.Created.Equal(v015Day) || answered.Muted {
		t.Fatalf("answered thread = %+v", answered)
	}

	// One session's threads, including one an ended session started.
	page, err = s.threads(ctx, wire.ThreadFilter{Session: "dev01/alpha"}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	order = order[:0]
	for _, th := range page.Threads {
		order = append(order, th.ID)
	}
	if want := []string{"0000000e", "0000000b", "0000000a"}; !slices.Equal(order, want) {
		t.Fatalf("alpha's threads = %v; want %v", order, want)
	}

	view, err := s.thread(ctx, "0000000a", 0)
	if err != nil {
		t.Fatal(err)
	}
	if ids := messageIDs(view.Messages); !slices.Equal(ids, []string{"m1", "m2"}) {
		t.Fatalf("thread messages = %v", ids)
	}
	for _, m := range view.Messages {
		if m.Person || m.State != wire.StateDelivered || m.Kind != wire.KindMessage {
			t.Errorf("v0.15.0 message = %+v", m)
		}
	}
	if !view.Messages[1].Sent.Equal(v015Day.Add(30 * time.Second)) {
		t.Errorf("m2 sent %v", view.Messages[1].Sent)
	}
}

func TestV015InboxAndStats(t *testing.T) {
	s := openV015(t)
	ctx := context.Background()

	inbox, err := s.inbox(ctx, "a", 0)
	if err != nil {
		t.Fatal(err)
	}
	if ids := messageIDs(inbox); !slices.Equal(ids, []string{"m6", "m3", "m2", "m1"}) {
		t.Fatalf("alpha's inbox = %v", ids)
	}
	if inbox[0].State != wire.StateUnconfirmed || inbox[0].Reason != "no acknowledgement" {
		t.Errorf("m6 = %+v", inbox[0])
	}

	st := stats(t, s, v015Day.Add(time.Hour), 2*time.Hour)
	want := wire.MessageStats{Sent: 6, Delivered: 2, Queued: 1, Held: 1, Unconfirmed: 1, Failed: 1}
	if st.Messages != want {
		t.Errorf("messages = %+v; want %+v", st.Messages, want)
	}
	if a := st.Asks; a.Asked != 5 || a.Answered != 1 || a.Unanswered != 4 || a.ReplyMedianSeconds != 30 {
		t.Errorf("asks = %+v", a)
	}
	if st.PersonMessages != 0 {
		t.Errorf("person messages = %d", st.PersonMessages)
	}
}

func TestV015ThreadTakesAReply(t *testing.T) {
	s := openV015(t)
	ctx := context.Background()
	at(t, v015Day.Add(24*time.Hour))

	// Alpha answers gamma on v0.15.0's thread without naming gamma, across hosts.
	m := send(t, s, "a", wire.SendRequest{ID: "m7", Thread: "0000000a", Text: "merged, thanks"})
	if m.Thread != "0000000a" || m.To != "c" || m.ToHost != "mac01" || m.ToTitle != "gamma" || m.State != wire.StateQueued {
		t.Fatalf("reply = %+v", m)
	}
	pending, err := s.pending(ctx, "mac01")
	if err != nil {
		t.Fatal(err)
	}
	if ids := messageIDs(pending); !slices.Equal(ids, []string{"m7"}) {
		t.Fatalf("mac01's pending = %v", ids)
	}

	// The reply moves the thread to the top, as a thread created today would.
	page, err := s.threads(ctx, wire.ThreadFilter{}, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Threads) != 1 || page.Threads[0].ID != "0000000a" || page.Threads[0].Messages != 3 || page.Threads[0].Last.ID != "m7" {
		t.Fatalf("threads after the reply = %+v", page)
	}

	// And gamma can answer back on it.
	back := send(t, s, "c", wire.SendRequest{ID: "m8", Thread: "0000000a", Text: "np"})
	if back.To != "a" || back.ToHost != "dev01" {
		t.Fatalf("gamma's answer = %+v", back)
	}
}
