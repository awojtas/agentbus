package standalone

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// A service keeps `agentbus broker` or `agentbus daemon` running for this user: a systemd user
// unit on Linux and WSL, and a task that starts at logon on Windows. Neither needs administrator
// rights.

// ServiceName is the unit's or task's name for command, "broker" or "daemon".
func ServiceName(command string) string { return "agentbus-" + command }

// LogPath is where a Windows task's command logs, since it has no terminal; systemd keeps a unit's
// output in the journal instead.
func LogPath(command string) (string, error) {
	dir, err := Dir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, ServiceName(command)+".log"), nil
}

// executable is the running agentbus binary, which the service runs. Under npm that is the
// platform binary inside the package, not the node shim, so the service needs no node.
func executable() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(exe)
}

// build names the bytes of exe, so a service's definition changes when the binary under the same
// path does, as an npm upgrade leaves it, and ServiceCurrent then says it is out of date.
func build(exe string) (string, error) {
	f, err := os.Open(exe)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// definition is the service file InstallService writes for command and flags, and where.
func definition(command string, flags []string) (path string, data []byte, err error) {
	exe, err := executable()
	if err != nil {
		return "", nil, err
	}
	b, err := build(exe)
	if err != nil {
		return "", nil, err
	}
	path, data, err = serviceFile(command, exe, b, flags)
	return path, data, err
}

// ServiceInstalled reports whether a service for command is installed, from any binary.
func ServiceInstalled(command string) bool {
	path, _, err := definition(command, nil)
	if err != nil {
		return false
	}
	_, err = os.Stat(path)
	return err == nil
}

// ServiceCurrent reports whether the service installed for command is the one InstallService would
// install now for flags, from this binary. It says nothing about whether the service is running.
func ServiceCurrent(command string, flags []string) bool {
	path, want, err := definition(command, flags)
	if err != nil {
		return false
	}
	have, err := os.ReadFile(path)
	return err == nil && bytes.Equal(have, want)
}

// run runs a service manager's command; tests replace it.
var run = runCommand

func runCommand(name string, args ...string) error {
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, bytes.TrimSpace(out))
	}
	return nil
}

// systemdUnit is a user unit that runs exe, whose build is b, with args and restarts it when it
// fails.
func systemdUnit(command, exe, b string, args []string) string {
	q := make([]string, 0, len(args)+1)
	for _, a := range append([]string{exe}, args...) {
		q = append(q, systemdQuote(a))
	}
	return fmt.Sprintf(`[Unit]
Description=agentbus %s (build %s)
Wants=network-online.target
After=network-online.target

[Service]
ExecStart=%s
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
`, command, b, strings.Join(q, " "))
}

// systemdQuote quotes s as one word of ExecStart: inside double quotes a backslash and a quote are
// escaped, and systemd's own % and $ expansions are doubled away.
func systemdQuote(s string) string {
	s = strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`).Replace(s)
	return `"` + s + `"`
}

// taskXML is a Task Scheduler task that runs exe, whose build is b, with args at user's logon,
// without administrator rights, with no time limit, restarting it when it fails.
func taskXML(command, user, exe, b string, args []string) []byte {
	esc := func(s string) string {
		var b bytes.Buffer
		xml.EscapeText(&b, []byte(s))
		return b.String()
	}
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = windowsQuote(a)
	}
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>agentbus %s (build %s)</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <UserId>%s</UserId>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>%s</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <StartWhenAvailable>true</StartWhenAvailable>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>%s</Command>
      <Arguments>%s</Arguments>
    </Exec>
  </Actions>
</Task>
`, esc(command), esc(b), esc(user), esc(user), esc(exe), esc(strings.Join(q, " "))))
}

// windowsQuote quotes s for a Windows command line. The arguments are agentbus's own words and a
// file path, which can't hold a quote, so only spaces and a trailing backslash need care.
func windowsQuote(s string) string {
	if s != "" && !strings.ContainsAny(s, " \t") {
		return s
	}
	trail := len(s) - len(strings.TrimRight(s, `\`))
	return `"` + s + strings.Repeat(`\`, trail) + `"`
}
