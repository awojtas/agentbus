package endpoint

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ErrLocked is returned by Lock when another process holds the lock.
var ErrLocked = errors.New("another agentbus daemon holds the lock")

// Lock makes dir user-only and takes its daemon lock, which the operating system releases if the
// process dies. Listen alone can't stop two daemons that start together from both removing and
// recreating the socket, so a daemon takes this first.
func Lock(dir string) (io.Closer, error) {
	if err := UserOnlyDir(dir); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "daemon.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f); err != nil {
		f.Close()
		if errors.Is(err, ErrLocked) {
			return nil, err
		}
		return nil, fmt.Errorf("lock %s: %w", f.Name(), err)
	}
	return f, nil
}
