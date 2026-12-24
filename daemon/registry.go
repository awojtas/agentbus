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
	"github.com/awojtas/agentbus/v3/wire"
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
	wire.Registration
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
	for i, t := range title.CleanAll(titles) {
		e := list[i]
		if t == "" {
			dropped = append(dropped, fmt.Errorf("%s: dropped session %s: nothing in its title is printable", path, e.ID))
			continue
		}
		e.Title, e.Asked = t, title.Clean(e.asked())
		r.m[e.ID] = e
	}
	return r, errors.Join(dropped...)
}

func (r *registry) get(id string) (wire.Registration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.m[id]
	return e.Registration, ok
}

func (r *registry) all() []wire.Registration {
	entries := r.entries()
	out := make([]wire.Registration, len(entries))
	for i, e := range entries {
		out[i] = e.Registration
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

// put keeps reg, under the title it was given, as having asked for title asked.
func (r *registry) put(reg wire.Registration, asked string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[reg.ID] = entry{Registration: reg, Asked: asked}
	return r.saveLocked()
}

// remove drops ids and reports whether any was registered.
func (r *registry) remove(ids ...string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	found := false
	for _, id := range ids {
		if _, ok := r.m[id]; ok {
			delete(r.m, id)
			found = true
		}
	}
	if !found {
		return false, nil
	}
	return true, r.saveLocked()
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
