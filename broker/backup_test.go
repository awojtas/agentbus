package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/awojtas/agentbus/v3/wire"
)

// contents is every thread and message in s, by ID.
func contents(t *testing.T, s *Store) (threads map[string]string, messages map[string]string) {
	t.Helper()
	threads, messages = map[string]string{}, map[string]string{}
	for q, into := range map[string]map[string]string{
		`SELECT id, a || ' ' || b FROM threads`:                            threads,
		`SELECT id, thread || ' ' || from_id || ' ' || text FROM messages`: messages,
	} {
		rows, err := s.db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id, v string
			if err := rows.Scan(&id, &v); err != nil {
				t.Fatal(err)
			}
			into[id] = v
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return threads, messages
}

func TestBackupWhileSending(t *testing.T) {
	s := open(t)
	s.SetLimits(Limits{SenderPerMinute: 1 << 20, PairPerMinute: 1 << 20})
	ctx := context.Background()
	register(t, s, "host1", "a", "alpha")
	recipients := []string{"beta", "gamma", "delta", "epsilon"}
	for i, title := range recipients {
		register(t, s, "host2", fmt.Sprintf("r%d", i), title)
	}

	var sent atomic.Int64
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			_, err := s.send(ctx, "a", wire.SendRequest{ID: fmt.Sprintf("m%d", i), To: recipients[i%len(recipients)], Text: "hi"})
			var we *wire.Error
			if errors.As(err, &we) && we.Code == wire.ErrQueueFull {
				continue
			}
			if err != nil {
				done <- err
				return
			}
			sent.Add(1)
		}
	}()
	for sent.Load() < 20 {
		if len(done) > 0 {
			break
		}
	}

	path := filepath.Join(t.TempDir(), "copy.db")
	n, err := s.Backup(ctx, path)
	close(stop)
	if sendErr := <-done; sendErr != nil {
		t.Fatalf("sending: %v", sendErr)
	}
	if err != nil {
		t.Fatalf("backup: %v", err)
	}

	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 {
		t.Fatalf("the copy's mode is %v; want user-only", fi.Mode())
	}
	c, err := Open(path)
	if err != nil {
		t.Fatalf("opening the copy: %v", err)
	}
	defer c.Close()
	ct, cm := contents(t, c)
	st, sm := contents(t, s)
	if len(ct) != n || n == 0 {
		t.Fatalf("Backup said %d threads; the copy holds %d", n, len(ct))
	}
	// The copy is the store at one moment: everything in it is in the store, unchanged.
	for id, v := range ct {
		if st[id] != v {
			t.Errorf("thread %s: copy %q, store %q", id, v, st[id])
		}
	}
	for id, v := range cm {
		if sm[id] != v {
			t.Errorf("message %s: copy %q, store %q", id, v, sm[id])
		}
	}

	// Once sends stop, a backup holds exactly what the store does.
	quiet := filepath.Join(t.TempDir(), "quiet.db")
	if _, err := s.Backup(ctx, quiet); err != nil {
		t.Fatal(err)
	}
	q, err := Open(quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	qt, qm := contents(t, q)
	if !reflect.DeepEqual(qt, st) || !reflect.DeepEqual(qm, sm) {
		t.Fatalf("a quiet backup holds %d threads and %d messages; the store %d and %d", len(qt), len(qm), len(st), len(sm))
	}
}

func TestBackupRefusesAnExistingFile(t *testing.T) {
	s := open(t)
	dir := t.TempDir()
	for name, body := range map[string]string{"full.db": "keep me", "empty.db": ""} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Backup(context.Background(), path); err == nil || !strings.Contains(err.Error(), "exists") {
			t.Errorf("%s: %v, want a refusal", name, err)
		}
		if got, _ := os.ReadFile(path); string(got) != body {
			t.Errorf("%s was overwritten: %q", name, got)
		}
	}
}
