package broker

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// logged captures what the default logger writes until the test ends.
func logged(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	was := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(was) })
	return &buf
}

func history(t *testing.T, s *Store) wire.History {
	t.Helper()
	h, err := s.history(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return *h
}

func TestANewStoreSaysWhenItsHistoryStarts(t *testing.T) {
	created := time.Date(2026, 12, 20, 12, 59, 0, 0, time.UTC)
	s := openAt(t, created)
	at(t, created.Add(84*time.Hour))
	if h := history(t, s); !h.Since.Equal(created) || h.Upgraded {
		t.Errorf("history = %+v; want since %v, not upgraded", h, created)
	}
}

func TestStatsOverAPeriodBeforeTheHistoryIsCutShort(t *testing.T) {
	created := time.Date(2026, 12, 20, 12, 59, 0, 0, time.UTC)
	s := openAt(t, created)
	s.SetRetention(0)
	register(t, s, "host1", "a", "alpha")
	register(t, s, "host2", "b", "beta")
	sendAt(t, s, created.Add(time.Hour), "a", wire.SendRequest{ID: "m1", To: "beta", Text: "one"})

	end := created.Add(84 * time.Hour)
	st := stats(t, s, end, 108*time.Hour)
	if !st.Since.Equal(created) || st.History == nil || !st.History.Since.Equal(created) || st.History.Upgraded {
		t.Errorf("stats since %v, history %+v; want both %v", st.Since, st.History, created)
	}
	if st.Messages.Sent != 1 {
		t.Errorf("sent = %d, want 1", st.Messages.Sent)
	}
	// A period inside the history is as asked.
	if st := stats(t, s, end, 24*time.Hour); !st.Since.Equal(end.Add(-24 * time.Hour)) {
		t.Errorf("24h stats since %v", st.Since)
	}
}

func TestThreadsCarryTheHistoryStart(t *testing.T) {
	created := time.Date(2026, 12, 20, 12, 59, 0, 0, time.UTC)
	s := openAt(t, created)
	page, err := s.threads(context.Background(), wire.ThreadFilter{}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if page.History == nil || !page.History.Since.Equal(created) {
		t.Errorf("threads history = %+v; want since %v", page.History, created)
	}
}

func TestOpeningANewDatabaseWarns(t *testing.T) {
	buf := logged(t)
	path := filepath.Join(t.TempDir(), "broker.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if out := buf.String(); !strings.Contains(out, "level=WARN") || !strings.Contains(out, path) {
		t.Errorf("opening a new database logged %q; want a warning naming %s", out, path)
	}

	buf.Reset()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if out := buf.String(); out != "" {
		t.Errorf("opening an existing database logged %q", out)
	}
}

// A database from before the broker recorded its start holds no created time: its history starts at
// its oldest message, here v0.15.0's day, and says it was upgraded.
func TestAnUpgradedDatabaseSaysItsHistoryStartIsInferred(t *testing.T) {
	buf := logged(t)
	s := openV015(t)
	if h := history(t, s); !h.Since.Equal(v015Day) || !h.Upgraded {
		t.Errorf("history = %+v; want since %v, upgraded", h, v015Day)
	}
	if strings.Contains(buf.String(), "level=WARN") {
		t.Errorf("upgrading a database warned: %q", buf.String())
	}
}

// An upgraded database's unreached sends from before its oldest message are still held, so its history
// reaches back to their hour; a new database's history doesn't move back to the hour it was created in.
func TestAnUpgradedDatabasesHistoryHoldsItsUnreachedSends(t *testing.T) {
	s := openV015(t)
	ctx := context.Background()
	early := v015Day.Add(-3 * time.Hour)
	if _, err := s.db.Exec(`INSERT INTO unreached (hour, reason, by_role, n) VALUES (?, ?, 0, 2)`,
		early.UnixNano(), string(wire.ErrUnknownTo)); err != nil {
		t.Fatal(err)
	}
	if h := history(t, s); !h.Since.Equal(early) {
		t.Errorf("history since %v, want the unreached hour %v", h.Since, early)
	}
	s.SetRetention(0)
	st, err := s.Stats(ctx, early.Add(-24*time.Hour))
	if err != nil || st.Unreached.UnknownTitle != 2 {
		t.Errorf("stats = %+v, %v; want the 2 unreached sends counted", st.Unreached, err)
	}

	created := time.Date(2026, 12, 20, 12, 59, 0, 0, time.UTC)
	n := openAt(t, created)
	if _, err := n.db.Exec(`INSERT INTO unreached (hour, reason, by_role, n) VALUES (?, ?, 0, 1)`,
		created.Truncate(time.Hour).UnixNano(), string(wire.ErrUnknownTo)); err != nil {
		t.Fatal(err)
	}
	if h := history(t, n); !h.Since.Equal(created) {
		t.Errorf("new database's history since %v, want %v", h.Since, created)
	}
}
