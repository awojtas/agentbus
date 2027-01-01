package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/internal/endpoint"
)

// maxReported bounds the sessions reported keeps; past it those longest gone are forgotten.
const maxReported = 1000

// reported is the broker IDs of the sessions this host's daemons have reported, kept in a file in the
// daemon's user-only directory. A session that ends leaves the registry, or the host's list, while
// messages still wait for it; this is how each of them is known to be for a session that ended.
type reported struct {
	path string
	mu   sync.Mutex
	// m is when each was last reported. The file is written only for a new one, so its times can be older.
	m map[string]time.Time
}

func loadReported(path string) (*reported, error) {
	r := &reported{path: path, m: map[string]time.Time{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return r, nil
	} else if err != nil {
		return r, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	var m map[string]time.Time
	if err := json.Unmarshal(data, &m); err != nil {
		return r, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	if m != nil {
		r.m = m
	}
	return r, nil
}

// add records sessions as reported now.
func (r *reported) add(sessions []session) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	found := false
	for _, s := range sessions {
		if _, ok := r.m[s.Broker]; !ok {
			found = true
		}
		r.m[s.Broker] = now
	}
	if !found {
		return nil
	}
	for len(r.m) > maxReported {
		oldest, at := "", time.Time{}
		for id, t := range r.m {
			if oldest == "" || t.Before(at) {
				oldest, at = id, t
			}
		}
		delete(r.m, oldest)
	}
	data, err := json.Marshal(r.m)
	if err != nil {
		return err
	}
	return endpoint.WriteAtomic(r.path, data)
}

func (r *reported) has(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.m[id]
	return ok
}
