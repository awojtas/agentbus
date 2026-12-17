package standalone

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// A service follows the binary it was installed from: when an upgrade replaces that binary, the
// broker or daemon stops and exits non-zero, and the service manager, which restarts it on
// failure, starts the new one. So upgrading agentbus is only installing it.

// RunningBuild is the build of the running binary.
func RunningBuild() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return build(exe)
}

// WaitForUpgrade reports, once the binary at path is a build other than running, that an upgrade
// replaced it. The new build must read the same twice, a check apart, so a binary an upgrade is
// still writing isn't taken for one. It reports false when ctx ends first.
func WaitForUpgrade(ctx context.Context, path, running string, every time.Duration) bool {
	t := time.NewTicker(every)
	defer t.Stop()
	seen := ""
	for {
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
		}
		b, err := build(path)
		switch {
		case err != nil || b == running:
			seen = "" // missing, mid-replace, or put back
		case b == seen:
			return true
		default:
			seen = b
		}
	}
}

// StageUpgrade puts the binary at from in place of the copy command's service runs, on Windows,
// so its next start runs the upgrade. Elsewhere the service runs from itself and it does nothing.
func StageUpgrade(command, from string) error {
	to, err := copyPath(command)
	if err != nil || to == "" {
		return err
	}
	return stage(from, to)
}

// stage copies from to to. Windows lets a running binary be renamed but not overwritten, so a
// binary already at to moves aside first, to be removed by removeAside once nothing runs it.
func stage(from, to string) error {
	data, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
		return err
	}
	removeAside(to)
	tmp := to + ".new"
	if err := os.WriteFile(tmp, data, 0o755); err != nil {
		return err
	}
	if _, err := os.Stat(to); err == nil {
		if err := os.Rename(to, fmt.Sprintf("%s.old-%d", to, time.Now().UnixNano())); err != nil {
			os.Remove(tmp)
			return err
		}
	}
	return os.Rename(tmp, to)
}

// removeAside removes the binaries stage moved aside from to. One still running can't be removed
// on Windows, so it stays for a later start.
func removeAside(to string) {
	old, _ := filepath.Glob(to + ".old-*")
	for _, p := range old {
		os.Remove(p)
	}
}
