package daemon

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/awojtas/agentbus/v3/wire"
)

// session is a registration, or a session the host lists, with the ID the broker knows it by.
//
// Everything that comes from the broker, the delivery queues included, names a session by its broker
// ID; everything on the local API names it by its registration's ID. The two differ only for a Claude
// Code session that goes by its messaging socket (docs/api.md, Session IDs).
type session struct {
	wire.Registration
	// Broker is empty only in a registry kept from before it was recorded.
	Broker string `json:"broker,omitempty"`
	// Start tells the session's process from a later one given the same process ID (procStart).
	Start string `json:"start,omitempty"`
}

// bySocket reports whether the session goes by its own messaging socket's path, which holds nothing
// but its process ID: another host, or a later process on this one, can have the same.
func (s session) bySocket() bool {
	return s.Harness == wire.HarnessClaude && s.ID == s.Handle.ClaudeSocket
}

// replaced reports whether the session's process ID now belongs to another process.
func (s session) replaced() bool {
	return s.Start != "" && s.Handle.PID > 0 && !sameStart(s.Start, procStart(s.Handle.PID))
}

// sameStart takes a start that couldn't be read as no evidence of another process.
func sameStart(a, b string) bool { return a == b || a == "" || b == "" }

// identify gives r its broker ID: the one it has, when the same process is registering again.
func (d *daemon) identify(r wire.Registration) session {
	s := session{Registration: r, Broker: r.ID}
	if r.Handle.PID > 0 {
		s.Start = procStart(r.Handle.PID)
	}
	if !s.bySocket() {
		return s
	}
	if prev, ok := d.reg.get(r.ID); ok && prev.bySocket() && prev.Handle.PID == r.Handle.PID && sameStart(prev.Start, s.Start) {
		s.Broker = prev.Broker
		if s.Start == "" {
			s.Start = prev.Start
		}
		return s
	}
	sum := sha256.Sum256([]byte(d.cfg.Host + "\x00" + r.ID + "\x00" + s.Start))
	s.Broker = fmt.Sprintf("claude-%x", sum[:16])
	return s
}

// otherPrefix marks, on the local API, a broker ID that is also the local ID of a session here but
// isn't that session: one that ended before this host's IDs were its own, or one on a host whose
// daemon is older. Without it a client matching IDs would take one for the other.
const otherPrefix = "other:"

// ids translates session IDs between the local API and the broker, for the sessions here whose two
// differ. Any other ID is the same on both sides.
type ids struct {
	toBroker, toLocal map[string]string
}

func (d *daemon) ids() ids {
	t := ids{map[string]string{}, map[string]string{}}
	registered, discovered := d.sessions()
	for _, s := range slices.Concat(registered, discovered) {
		if s.Broker != s.ID {
			t.toBroker[s.ID], t.toLocal[s.Broker] = s.Broker, s.ID
		}
	}
	return t
}

// out is the broker's name for name, which is a session's local ID or, as it is, anything else that
// can name one.
func (t ids) out(name string) string {
	if b, ok := t.toBroker[name]; ok {
		return b
	}
	if rest, ok := strings.CutPrefix(name, otherPrefix); ok && t.toBroker[rest] != "" {
		return rest
	}
	return name
}

func (t ids) in(id *string) {
	if l, ok := t.toLocal[*id]; ok {
		*id = l
	} else if _, ok := t.toBroker[*id]; ok {
		*id = otherPrefix + *id
	}
}

func (t ids) sessions(list []wire.Session) {
	for i := range list {
		t.in(&list[i].ID)
	}
}

func (t ids) message(m *wire.Message) {
	t.in(&m.From)
	t.in(&m.To)
}

func (t ids) messages(list []wire.Message) {
	for i := range list {
		t.message(&list[i])
	}
}

func (t ids) thread(th *wire.Thread) {
	t.in(&th.A.ID)
	t.in(&th.B.ID)
	t.message(&th.Last)
	if th.Queued != nil {
		t.in(&th.Queued.Recipient.ID)
	}
}

// answer puts local IDs in v, the broker's answer, and in its refusal. It returns v, since some
// answers are values.
func (t ids) answer(v any, err error) any {
	var we *wire.Error
	if errors.As(err, &we) {
		t.sessions(we.Candidates)
		for b, l := range t.toLocal {
			we.Message = strings.ReplaceAll(we.Message, b, l)
		}
	}
	switch v := v.(type) {
	case []wire.Session:
		t.sessions(v)
	case []wire.Message:
		t.messages(v)
	case wire.Message:
		t.message(&v)
		return v
	case wire.ThreadPage:
		for i := range v.Threads {
			t.thread(&v.Threads[i])
		}
	case wire.ThreadView:
		t.thread(&v.Thread)
		t.messages(v.Messages)
		return v
	}
	return v
}
