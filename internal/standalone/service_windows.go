package standalone

import (
	"encoding/binary"
	"os"
	"os/user"
	"unicode/utf16"

	"golang.org/x/sys/windows"
)

// InstallService registers and starts a Task Scheduler task running `agentbus <command> <flags>
// --log <LogPath>` at this user's logon, and returns its name. Installing again replaces the task
// and restarts it.
func InstallService(command string, flags []string) (string, error) {
	exe, err := executable()
	if err != nil {
		return "", err
	}
	u, err := user.Current()
	if err != nil {
		return "", err
	}
	logPath, err := LogPath(command)
	if err != nil {
		return "", err
	}
	dir, err := Dir()
	if err != nil {
		return "", err
	}
	args := append(append([]string{command}, flags...), "--log", logPath)
	f, err := os.CreateTemp(dir, ".task-*.xml")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(utf16LE(taskXML(command, u.Username, exe, args)))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", err
	}
	name := ServiceName(command)
	_ = run("schtasks", "/End", "/TN", name) // a task that isn't installed or running has nothing to end
	if err := run("schtasks", "/Create", "/TN", name, "/XML", f.Name(), "/F"); err != nil {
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
	return run("schtasks", "/Delete", "/TN", name, "/F")
}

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
