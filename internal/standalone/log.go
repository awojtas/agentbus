package standalone

import (
	"os"
)

// maxLog is the size past which OpenLog sets the log aside, so a service's log stays bounded.
const maxLog = 10 << 20

// OpenLog opens path for appending, first moving a log past maxLog to path.old, replacing the one
// before.
func OpenLog(path string) (*os.File, error) {
	if fi, err := os.Stat(path); err == nil && fi.Size() > maxLog {
		os.Remove(path + ".old")
		if err := os.Rename(path, path+".old"); err != nil {
			return nil, err
		}
	}
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
}
