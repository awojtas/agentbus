package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/title"
)

// registry is this host's registered sessions with their handles, kept in a file in the daemon's
// user-only directory so a restarted daemon still reaches sessions that registered before it.
type registry struct {
	path string
	mu   sync.Mutex
	m    map[string]entry
}

// entry is a registration under the title it was given, with the title it asked for, which it gets
// back once no other live session on the host holds it.
type entry struct {
	session
	// Asked is empty in a registry kept from before it was recorded; Title stands in for it then.
	Asked string `json:"asked,omitempty"`
}

func (e entry) asked() string {
	if e.Asked == "" {
		return e.Title
	}
	return e.Asked
}

func loadRegistry(path string) (*registry, error) {
	r := &registry{path: path, m: map[string]entry{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return r, nil
	} else if err != nil {
		// The daemon logs this and carries on, so the registry must still be usable.
		return r, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	var list []entry
	if err := json.Unmarshal(data, &list); err != nil {
		// A corrupt file loses only registrations, which each session's next start restores.
		return r, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	// A registry kept from before titles were cleaned.
	titles := make([]string, len(list))
	for i, e := range list {
		titles[i] = e.Title
	}
	var dropped []error
	adopted := false
	for i, t := range title.CleanAll(titles) {
		e := list[i]
		if t == "" {
			dropped = append(dropped, fmt.Errorf("%s: dropped session %s: nothing in its title is printable", path, e.ID))
			continue
		}
		e.Title, e.Asked = t, title.Clean(e.asked())
		if e.Broker == "" {
			// Registered with a daemon from before broker IDs, which reported it under its own. It keeps
			// that until it ends, and with it its threads and queued messages.
			e.Broker, adopted = e.ID, true
			if e.Handle.PID > 0 {
				e.Start = procStart(e.Handle.PID)
			}
		}
		r.m[e.ID] = e
	}
	if adopted {
		if err := r.saveLocked(); err != nil {
			dropped = append(dropped, err)
		}
	}
	return r, errors.Join(dropped...)
}

func (r *registry) get(id string) (session, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.m[id]
	return e.session, ok
}

// speaker finds the session that id, a subagent's, speaks for.
func (r *registry) speaker(id string) (session, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.m {
		if slices.Contains(e.Subagents, id) {
			return e.session, true
		}
	}
	return session{}, false
}

func (r *registry) all() []session {
	entries := r.entries()
	out := make([]session, len(entries))
	for i, e := range entries {
		out[i] = e.session
	}
	return out
}

func (r *registry) entries() []entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]entry, 0, len(r.m))
	for _, e := range r.m {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b entry) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// put keeps s, under the title it was given, as having asked for title asked.
func (r *registry) put(s session, asked string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[s.ID] = entry{session: s, Asked: asked}
	return r.saveLocked()
}

// remove drops id and reports whether it was registered.
func (r *registry) remove(id string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.m[id]; !ok {
		return false, nil
	}
	delete(r.m, id)
	return true, r.saveLocked()
}

// drop removes sessions that have ended, except one whose ID a new process has registered since.
func (r *registry) drop(ended []session) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	found := false
	for _, s := range ended {
		if e, ok := r.m[s.ID]; ok && e.Handle == s.Handle && e.Start == s.Start {
			delete(r.m, s.ID)
			found = true
		}
	}
	if !found {
		return nil
	}
	return r.saveLocked()
}

func (r *registry) saveLocked() error {
	list := make([]entry, 0, len(r.m))
	for _, e := range r.m {
		list = append(list, e)
	}
	data, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return endpoint.WriteAtomic(r.path, data)
}
