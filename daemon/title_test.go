package daemon

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/wire"
)

// A title over wire.MaxName is refused, whether it came from --title or AGENTBUS_TITLE, since the
// daemon can't tell which.
func TestRegistrationBoundsTitle(t *testing.T) {
	h := start(t)
	for name, title := range map[string]string{"empty title": "", "long title": strings.Repeat("t", wire.MaxName+1)} {
		_, err := h.cl.Register(context.Background(), wire.Registration{ID: "x", Title: title, Harness: wire.HarnessOther})
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := h.cl.Register(context.Background(), wire.Registration{ID: "x", Title: strings.Repeat("t", wire.MaxName), Harness: wire.HarnessOther}); err != nil {
		t.Errorf("a title of wire.MaxName bytes: %v", err)
	}
}

// A line break in a title would split the header of each message the session sends.
func TestATitleWithALineBreakIsCleaned(t *testing.T) {
	var claude *fakeClaude
	ready := make(chan struct{})
	h := startWith(t, func(context.Context) ([]wire.Registration, error) {
		select {
		case <-ready:
		default:
			return nil, nil
		}
		listed := func(id, title string) wire.Registration {
			return wire.Registration{ID: id, Title: title, Harness: wire.HarnessClaude,
				Handle: wire.Handle{ClaudeSocket: claude.sock, ClaudeToken: "tok", PID: os.Getpid()}}
		}
		return []wire.Registration{listed("d2", "listed\tone"), listed("d1", "listed\none"), listed("d3", "\n")}, nil
	})
	claude = h.claude
	close(ready)

	s, err := h.cl.Register(context.Background(), wire.Registration{ID: "r1", Title: "two\r\nlines", Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: h.claude.sock, ClaudeToken: "tok", PID: os.Getpid()}})
	if err != nil || s.Title != "two lines" {
		t.Fatalf("registered as %q, %v", s.Title, err)
	}
	s, err = h.cl.Register(context.Background(), wire.Registration{ID: "r2", Title: "two\nlines", Harness: wire.HarnessOther,
		Handle: wire.Handle{PID: os.Getpid()}})
	if err != nil || s.Title != "two lines-2" {
		t.Fatalf("a second title the same once cleaned registered as %q, %v", s.Title, err)
	}
	h.waitListedAs(t, "r1", "two lines")
	h.waitListedAs(t, "r2", "two lines-2")
	h.waitListedAs(t, "d1", "listed one")
	h.waitListedAs(t, "d2", "listed one-2")
	if sessions, err := h.cl.Sessions(context.Background()); err != nil || slices.ContainsFunc(sessions, func(s wire.Session) bool { return s.ID == "d3" }) {
		t.Errorf("sessions = %+v, %v, want none with nothing printable in its title", sessions, err)
	}

	for i, c := range []struct{ from, to, title string }{{"r1", "listed one", "two lines"}, {"d1", "two lines", "listed one"}} {
		m, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m" + strconv.Itoa(i), From: wire.Identity{idVar: c.from}, To: c.to, Text: "hi"})
		if err != nil || m.State != wire.StateDelivered {
			t.Fatalf("send to %q = %+v, %v", c.to, m, err)
		}
		if header, text, _ := strings.Cut(frame(m, sentAt(m.Sent, m.Sent)), "\n"); !strings.HasPrefix(header, "[agent message from h1/"+c.title+" · ") || text != "hi" {
			t.Errorf("header = %q, text = %q", header, text)
		}
	}
}

func TestRegistrationRefusesATitleWithNothingPrintable(t *testing.T) {
	h := start(t)
	_, err := h.cl.Register(context.Background(), wire.Registration{ID: "x", Title: "\n\t ", Harness: wire.HarnessOther})
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Errorf("err = %v, want bad_request", err)
	}
}

func TestKeptTitlesAreCleaned(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.json")
	old := &registry{path: path, m: map[string]entry{}}
	for _, r := range []struct{ id, title, asked string }{
		{"a", "two\nlines", "two\nlines"}, {"b", "two lines", "two lines"}, {"c", "own\nname-2", "own\nname"}, {"d", "\n", "\n"},
	} {
		if err := old.put(session{Registration: wire.Registration{ID: r.id, Title: r.title, Harness: wire.HarnessOther, Handle: wire.Handle{PID: os.Getpid()}}}, r.asked); err != nil {
			t.Fatal(err)
		}
	}
	reg, err := loadRegistry(path)
	if err == nil {
		t.Error("dropping a session went unsaid")
	}
	d := &daemon{log: slog.New(slog.NewTextHandler(io.Discard, nil)), reg: reg, discovered: map[string]session{}}
	d.retitle()
	got := map[string]string{}
	for _, r := range reg.all() {
		got[r.ID] = r.Title
	}
	if want := map[string]string{"a": "two lines-2", "b": "two lines", "c": "own name"}; !maps.Equal(got, want) {
		t.Errorf("titles = %q, want %q", got, want)
	}
}
