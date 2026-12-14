package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/awojtas/agentbus/v2/internal/endpoint"
	"github.com/awojtas/agentbus/v2/wire"
)

// registry is this host's registered sessions with their handles, kept in a file in the daemon's
// user-only directory so a restarted daemon still reaches sessions that registered before it.
type registry struct {
	path string
	mu   sync.Mutex
	m    map[string]wire.Registration
}

func loadRegistry(path string) (*registry, error) {
	r := &registry{path: path, m: map[string]wire.Registration{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return r, nil
	} else if err != nil {
		// The daemon logs this and carries on, so the registry must still be usable.
		return r, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	var list []wire.Registration
	if err := json.Unmarshal(data, &list); err != nil {
		// A corrupt file loses only registrations, which each session's next start restores.
		return r, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	for _, reg := range list {
		r.m[reg.ID] = reg
	}
	return r, nil
}

func (r *registry) get(id string) (wire.Registration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, ok := r.m[id]
	return reg, ok
}

func (r *registry) all() []wire.Registration {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]wire.Registration, 0, len(r.m))
	for _, reg := range r.m {
		out = append(out, reg)
	}
	slices.SortFunc(out, func(a, b wire.Registration) int { return strings.Compare(a.ID, b.ID) })
	return out
}

func (r *registry) put(reg wire.Registration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[reg.ID] = reg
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
	list := make([]wire.Registration, 0, len(r.m))
	for _, reg := range r.m {
		list = append(list, reg)
	}
	data, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return endpoint.WriteAtomic(r.path, data)
}
