package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

const day = 24 * time.Hour

func hasThread(t *testing.T, s *Store, id string) bool {
	t.Helper()
	_, err := s.thread(context.Background(), id, 0)
	if err == nil {
		return true
	}
	if code(t, err) != wire.ErrUnknownThread {
		t.Fatal(err)
	}
	return false
}

func prune(t *testing.T, s *Store, when time.Time) removed {
	t.Helper()
	at(t, when)
	r, err := s.prune(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRetentionRemovesThreadsPastThePeriod(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host1", "b", "bob")
	start := time.Now()
	old := sendAt(t, s, start, "a", wire.SendRequest{ID: "old", To: "bob", Text: "old"})
	in := sendAt(t, s, start.Add(2*day), "a", wire.SendRequest{ID: "in", To: "bob", Text: "kept"})
	reply := sendAt(t, s, start.Add(2*day), "b", wire.SendRequest{ID: "in-reply", Thread: in.Thread, Text: "ok"})
	deliver(t, s, old.ID, in.ID, reply.ID)

	r := prune(t, s, start.Add(DefaultRetention+day+time.Second))
	if hasThread(t, s, old.Thread) {
		t.Errorf("a thread 91 days quiet is still kept")
	}
	if _, err := s.message(context.Background(), old.ID); code(t, err) != wire.ErrNotFound {
		t.Errorf("the removed thread's message is still kept: %v", err)
	}
	view, err := s.thread(context.Background(), in.Thread, 0)
	if err != nil || len(view.Messages) != 2 {
		t.Errorf("a thread 89 days quiet lost messages: %+v, %v", view, err)
	}
	page, err := s.threads(context.Background(), wire.ThreadFilter{}, "", 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != in.Thread {
		t.Errorf("threads lists %+v, %v", page, err)
	}
	if r.threads != 1 || r.messages != 1 {
		t.Errorf("removed %+v, want one thread with one message", r)
	}
}

func TestRetentionKeepsAThreadWithAMessageStillWaiting(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host1", "b", "bob")
	start := time.Now()
	var threads []string
	for i, st := range []wire.State{wire.StateQueued, wire.StateHeld, wire.StateUnconfirmed, wire.StateFailed} {
		m := sendAt(t, s, start, "a", wire.SendRequest{ID: fmt.Sprint("m", i), To: "bob", Text: "x"})
		if st != wire.StateQueued {
			if err := s.setState(context.Background(), m.ID, st, ""); err != nil {
				t.Fatal(err)
			}
		}
		threads = append(threads, m.Thread)
	}
	prune(t, s, start.Add(200*day))
	for i, st := range []wire.State{wire.StateQueued, wire.StateHeld} {
		if !hasThread(t, s, threads[i]) {
			t.Errorf("an old thread with a %s message was removed", st)
		}
	}
	for i, st := range []wire.State{wire.StateUnconfirmed, wire.StateFailed} {
		if hasThread(t, s, threads[2+i]) {
			t.Errorf("an old thread whose message is %s is still kept", st)
		}
	}
}

func TestRetentionKeepsGoneSessionsAKeptThreadNames(t *testing.T) {
	s := open(t)
	start := time.Now()
	at(t, start)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host2", "b1", "bob")
	register(t, s, "host2", "c", "carol")
	ask := send(t, s, "a", wire.SendRequest{ID: "m1", To: "bob", Text: "which database?"})
	other := send(t, s, "c", wire.SendRequest{ID: "m2", To: "alice", Text: "hello"})
	deliver(t, s, ask.ID, other.ID)
	restart(t, s, "host2", "b1", "b2") // b1 ends now
	restart(t, s, "host2", "c", "c2")  // c ends now, and its only thread goes quiet

	// a's thread with bob is active yesterday; carol's thread isn't.
	at(t, start.Add(99*day))
	if _, err := s.post(context.Background(), ask.Thread, wire.PersonPost{ID: "m3", To: "alice", Text: "any news?"}); err != nil {
		t.Fatal(err)
	}
	deliver(t, s, "m3")
	r := prune(t, s, start.Add(100*day))

	all := listed(t, s)
	if _, ok := all["b1"]; !ok {
		t.Errorf("a gone session a kept thread names was removed")
	}
	if _, ok := all["c"]; ok {
		t.Errorf("a gone session nothing names is still kept")
	}
	if _, ok := all["c2"]; !ok {
		t.Errorf("a live session was removed")
	}
	if r.sessions != 1 {
		t.Errorf("removed %+v, want one session", r)
	}
	// The kept party is what a reply's refusal names.
	if _, err := s.send(context.Background(), "a", wire.SendRequest{ID: "m4", Thread: ask.Thread, Text: "x"}); code(t, err) != wire.ErrEnded {
		t.Errorf("a reply on the kept thread: %v, want %s", err, wire.ErrEnded)
	}
	page, err := s.threads(context.Background(), wire.ThreadFilter{Session: "host2/bob"}, "", 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != ask.Thread {
		t.Errorf("bob's threads after the pass: %+v, %v", page, err)
	}
}

func TestRetentionRemovesOldUnreachedHours(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alice")
	start := time.Now()
	ctx := context.Background()
	for _, when := range []time.Time{start, start.Add(50 * day)} {
		at(t, when)
		if _, err := s.send(ctx, "a", wire.SendRequest{ID: when.String(), To: "nobody", Text: "x"}); err == nil {
			t.Fatal("a send to nobody was taken")
		}
	}
	r := prune(t, s, start.Add(DefaultRetention+2*time.Hour))
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM unreached`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 || r.unreached != 1 {
		t.Errorf("%d unreached hours kept, %d removed; want the newer one kept", n, r.unreached)
	}
}

func TestRetentionZeroKeepsEverything(t *testing.T) {
	s := open(t)
	s.SetRetention(0)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host1", "b", "bob")
	start := time.Now()
	m := sendAt(t, s, start, "a", wire.SendRequest{ID: "m", To: "bob", Text: "x"})
	deliver(t, s, m.ID)
	restart(t, s, "host1", "b", "b2")
	if r := prune(t, s, start.Add(10*365*day)); r != (removed{}) {
		t.Errorf("removed %+v with retention off", r)
	}
	if !hasThread(t, s, m.Thread) {
		t.Errorf("a thread was removed with retention off")
	}
}

func TestRetentionWorksInBatches(t *testing.T) {
	s := open(t)
	s.SetLimits(Limits{SenderPerMinute: 1000, PairPerMinute: 1000})
	register(t, s, "host1", "a", "alice")
	register(t, s, "host1", "b", "bob")
	start := time.Now()
	n := 2*pruneBatch + 3
	for i := range n {
		m := sendAt(t, s, start, "a", wire.SendRequest{ID: fmt.Sprint("m", i), To: "bob", Text: "x"})
		deliver(t, s, m.ID)
	}
	if r := prune(t, s, start.Add(100*day)); r.threads != n || r.messages != n {
		t.Errorf("removed %+v, want %d threads", r, n)
	}
}

func TestStatsSaysWhenThePeriodIsCutShort(t *testing.T) {
	s := open(t)
	start := time.Now()
	at(t, start)
	st, err := s.Stats(context.Background(), start.Add(-200*day))
	if err != nil {
		t.Fatal(err)
	}
	if want := start.Add(-DefaultRetention); !st.Since.Equal(want) {
		t.Errorf("stats since %v, want the retention period's start %v", st.Since, want)
	}
	s.SetRetention(0)
	if st, _ := s.Stats(context.Background(), start.Add(-200*day)); !st.Since.Equal(start.Add(-200 * day)) {
		t.Errorf("stats with retention off since %v", st.Since)
	}
}

func TestServingRemovesWhatIsPastThePeriodAtOnce(t *testing.T) {
	s := open(t)
	register(t, s, "host1", "a", "alice")
	register(t, s, "host1", "b", "bob")
	m := send(t, s, "a", wire.SendRequest{ID: "m", To: "bob", Text: "x"})
	deliver(t, s, m.ID)
	// Aged in the database rather than with at, which the pass would race with.
	if _, err := s.db.Exec(`UPDATE messages SET sent = sent - ?`, int64(DefaultRetention+day)); err != nil {
		t.Fatal(err)
	}
	NewServer(s)
	for deadline := time.Now().Add(5 * time.Second); hasThread(t, s, m.Thread); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a served store kept a thread past the period")
		}
	}
}
