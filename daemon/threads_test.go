package daemon

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v2/wire"
)

func TestAPersonReadsPostsAndMutesThroughTheDaemon(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	m, err := h.send("m1", "recv", "hello")
	if err != nil || m.State != wire.StateDelivered {
		t.Fatalf("send = %+v, %v", m, err)
	}
	<-h.claude.got

	page, err := h.cl.Threads(ctx, "recv", "", 0)
	if err != nil || len(page.Threads) != 1 || page.Threads[0].ID != m.Thread {
		t.Fatalf("threads = %+v, %v", page, err)
	}
	v, ver, err := h.cl.Thread(ctx, m.Thread, 0, "")
	if err != nil || len(v.Messages) != 1 || v.Messages[0].State != wire.StateDelivered || ver == "" {
		t.Fatalf("thread = %+v %q, %v", v, ver, err)
	}

	// An agent can't post or mute as a person.
	agent := wire.Identity{idVar: "s1"}
	var we *wire.Error
	if _, err := h.cl.Post(ctx, m.Thread, wire.PersonPostRequest{ID: "p0", From: agent, To: "recv", Text: "x"}); !errors.As(err, &we) || we.Code != wire.ErrNotPerson {
		t.Fatalf("a post from a session: %v, want not_a_person", err)
	}
	if err := h.cl.Mute(ctx, wire.MuteRequest{From: agent, Thread: m.Thread, Muted: true}); !errors.As(err, &we) || we.Code != wire.ErrNotPerson {
		t.Fatalf("a mute from a session: %v, want not_a_person", err)
	}

	// A person's post reaches the session marked as theirs, with where a reply goes.
	posted, err := h.cl.Post(ctx, m.Thread, wire.PersonPostRequest{ID: "p1", To: "recv", Text: "over to you"})
	if err != nil || len(posted) != 1 || !posted[0].Person {
		t.Fatalf("post = %+v, %v", posted, err)
	}
	lines := <-h.claude.got
	content := lines[1]["message"].(map[string]any)["content"].(string)
	for _, want := range []string{`from-name="a person"`, "[message from a person, who reads this thread · thread " + m.Thread, "over to you"} {
		if !strings.Contains(content, want) {
			t.Errorf("content lacks %q:\n%s", want, content)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		v, _, err := h.cl.Thread(ctx, m.Thread, 0, "")
		if err != nil {
			t.Fatal(err)
		}
		if last := v.Messages[len(v.Messages)-1]; last.ID == "p1" && last.State == wire.StateDelivered {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the post is %s (%s), want delivered", last.State, last.Reason)
		}
	}

	if err := h.cl.Mute(ctx, wire.MuteRequest{Thread: m.Thread, Muted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.cl.Send(ctx, wire.SendRequest{ID: "m2", From: agent, Thread: m.Thread, Text: "more"}); !errors.As(err, &we) || we.Code != wire.ErrMuted {
		t.Fatalf("a reply on a muted thread: %v, want muted", err)
	}
	if err := h.cl.Mute(ctx, wire.MuteRequest{Session: "h1/sender", Muted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.send("m3", "recv", "x"); !errors.As(err, &we) || we.Code != wire.ErrMuted {
		t.Fatalf("a send from a muted session: %v, want muted", err)
	}
}
