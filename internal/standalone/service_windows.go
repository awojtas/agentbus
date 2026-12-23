package standalone

import (
	"encoding/binary"
	"os"
	"os/user"
	"path/filepath"
	"unicode/utf16"

	"golang.org/x/sys/windows"
)

// serviceFile is the Task Scheduler task running exe, whose build is b, as `agentbus <command>
// <flags> --log <LogPath>`, and where InstallService keeps it, so ServiceCurrent can compare it.
func serviceFile(command, exe, b string, flags []string) (string, []byte, error) {
	u, err := user.Current()
	if err != nil {
		return "", nil, err
	}
	logPath, err := LogPath(command)
	if err != nil {
		return "", nil, err
	}
	dir, err := Dir()
	if err != nil {
		return "", nil, err
	}
	run, err := copyPath(command)
	if err != nil {
		return "", nil, err
	}
	args := append(append([]string{command}, flags...), "--follow", exe, "--log", logPath)
	return filepath.Join(dir, ServiceName(command)+".xml"), utf16LE(taskXML(command, u.Username, run, b, args)), nil
}

// copyPath is the copy of the binary command's task runs: Windows won't let an upgrade replace a
// binary that is running, so the task runs a copy and follows the original.
func copyPath(command string) (string, error) {
	base, err := os.UserCacheDir() // %LOCALAPPDATA%
	if err != nil {
		return "", err
	}
	// Not bin, which the install script puts on PATH.
	return filepath.Join(base, "agentbus", "service", ServiceName(command)+".exe"), nil
}

// InstallService registers and starts a Task Scheduler task running `agentbus <command> <flags>
// --log <LogPath>` at this user's logon, and returns its name. Installing again replaces the task
// and restarts it.
func InstallService(command string, flags []string) (string, error) {
	path, task, err := definition(command, flags)
	if err != nil {
		return "", err
	}
	exe, err := executable()
	if err != nil {
		return "", err
	}
	if err := StageUpgrade(command, exe); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, task, 0o600); err != nil {
		return "", err
	}
	name := ServiceName(command)
	_ = run("schtasks", "/End", "/TN", name) // a task that isn't installed or running has nothing to end
	if err := run("schtasks", "/Create", "/TN", name, "/XML", path, "/F"); err != nil {
		return "", err
	}
	if err := run("schtasks", "/Run", "/TN", name); err != nil {
		return "", err
	}
	return name, nil
}

// UninstallService stops and removes the task InstallService made. With none installed it does
// nothing.
func UninstallService(command string) error {
	name := ServiceName(command)
	if run("schtasks", "/Query", "/TN", name) != nil {
		return nil
	}
	_ = run("schtasks", "/End", "/TN", name) // ending a task that isn't running fails harmlessly
	if err := run("schtasks", "/Delete", "/TN", name, "/F"); err != nil {
		return err
	}
	if dir, err := Dir(); err == nil {
		os.Remove(filepath.Join(dir, name+".xml"))
	}
	if cp, err := copyPath(command); err == nil {
		os.Remove(cp)
		removeAside(cp)
	}
	return nil
}

// StopsAtLogout reports nothing on Windows: a task always stops at sign-out, with no setting that
// setup could name to change it, so the README says so instead.
func StopsAtLogout() (username string, stops bool) { return "", false }

// utf16LE is s as UTF-16 with a byte-order mark, the encoding schtasks reads a task's XML in.
func utf16LE(s []byte) []byte {
	units := utf16.Encode([]rune(string(s)))
	out := make([]byte, 2, 2+2*len(units))
	binary.LittleEndian.PutUint16(out, 0xFEFF)
	for _, u := range units {
		out = binary.LittleEndian.AppendUint16(out, u)
	}
	return out
}

var freeConsole = windows.NewLazySystemDLL("kernel32.dll").NewProc("FreeConsole")

// DetachConsole lets go of the console window Windows opens for a task's console program, so the
// running service doesn't leave a window open on the user's desktop. Call it once logging goes to
// a file.
func DetachConsole() { freeConsole.Call() }
