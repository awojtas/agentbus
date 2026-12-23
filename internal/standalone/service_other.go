//go:build !windows

package standalone

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strings"
)

// unitPath is the user unit's file, in systemd's user search path under $XDG_CONFIG_HOME.
func unitPath(command string) (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "systemd", "user", ServiceName(command)+".service"), nil
}

// serviceFile is the user unit running exe, whose build is b, as `agentbus <command> <flags>`, and
// its path.
func serviceFile(command, exe, b string, flags []string) (string, []byte, error) {
	path, err := unitPath(command)
	if err != nil {
		return "", nil, err
	}
	args := append(append([]string{command}, flags...), "--follow", exe)
	return path, []byte(systemdUnit(command, exe, b, args)), nil
}

// copyPath is "": the unit runs the binary it was installed from, which an upgrade can replace
// while it runs.
func copyPath(string) (string, error) { return "", nil }

// InstallService installs and starts a systemd user unit running `agentbus <command> <flags>`, and
// returns its path. Installing again replaces the unit and restarts it.
func InstallService(command string, flags []string) (string, error) {
	path, unit, err := definition(command, flags)
	if err != nil {
		return "", err
	}
	if err := run("systemctl", "--user", "show-environment"); err != nil {
		return "", fmt.Errorf("systemd isn't running for this user (on WSL, set systemd=true under [boot] in /etc/wsl.conf and restart WSL): %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, unit, 0o644); err != nil {
		return "", err
	}
	name := ServiceName(command) + ".service"
	for _, args := range [][]string{{"daemon-reload"}, {"enable", name}, {"restart", name}} {
		if err := run("systemctl", append([]string{"--user"}, args...)...); err != nil {
			return "", err
		}
	}
	return path, nil
}

// UninstallService stops and removes the unit InstallService made. With none installed it does
// nothing.
func UninstallService(command string) error {
	path, err := unitPath(command)
	if err != nil {
		return err
	}
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err := run("systemctl", "--user", "disable", "--now", ServiceName(command)+".service"); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return run("systemctl", "--user", "daemon-reload")
}

// StopsAtLogout reports whether systemd stops this user's services when their last login ends, which
// it does unless lingering is on, and the name `loginctl enable-linger` takes to turn it on. When
// loginctl can't say, as without systemd, it reports false.
func StopsAtLogout() (username string, stops bool) {
	u, err := user.Current()
	if err != nil {
		return "", false
	}
	out, err := exec.Command("loginctl", "show-user", u.Uid, "--property=Linger").Output()
	if err != nil || strings.TrimSpace(string(out)) != "Linger=no" {
		return "", false
	}
	return u.Username, true
}

// DetachConsole does nothing outside Windows, where a service has no console to leave.
func DetachConsole() {}
