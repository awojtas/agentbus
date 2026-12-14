//go:build unix

package endpoint

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"
)

// Dir is $XDG_RUNTIME_DIR/agentbus, or agentbus-<uid> in the temp directory when that's unset.
func Dir() (string, error) {
	if rt := os.Getenv("XDG_RUNTIME_DIR"); rt != "" {
		return filepath.Join(rt, "agentbus"), nil
	}
	return filepath.Join(os.TempDir(), "agentbus-"+strconv.Itoa(os.Getuid())), nil
}

// userOnlyDir creates dir with mode 0700, or brings an existing one to 0700. In a shared temp
// directory another user could have made dir first, so it refuses a symlink or a directory owned
// by another uid; the checks and the chmod go through one descriptor opened without following links.
func userOnlyDir(dir string) error {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w (a symlink or not a directory?)", dir, err)
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if int(st.Uid) != os.Getuid() {
		return fmt.Errorf("%s is owned by uid %d, not this user", dir, st.Uid)
	}
	if st.Mode&0o777 != 0o700 {
		if err := unix.Fchmod(fd, 0o700); err != nil {
			return fmt.Errorf("chmod %s: %w", dir, err)
		}
	}
	return nil
}

// checkDir refuses to dial into a directory another user could have planted or can read.
func checkDir(dir string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || !ok {
		return fmt.Errorf("%s isn't a directory", dir)
	}
	if int(st.Uid) != os.Getuid() || fi.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s isn't private to this user", dir)
	}
	return nil
}
