//go:build unix

package daemon

import (
	"errors"

	"golang.org/x/sys/unix"
)

// alive reports whether a process with pid exists.
func alive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := unix.Kill(pid, 0)
	return err == nil || errors.Is(err, unix.EPERM)
}
