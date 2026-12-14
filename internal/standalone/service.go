package standalone

import (
	"bytes"
	"encoding/xml"
	"fmt"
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

// run runs a service manager's command; tests replace it.
var run = runCommand

func runCommand(name string, args ...string) error {
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, bytes.TrimSpace(out))
	}
	return nil
}

// systemdUnit is a user unit that runs exe with args and restarts it when it fails.
func systemdUnit(command, exe string, args []string) string {
	q := make([]string, 0, len(args)+1)
	for _, a := range append([]string{exe}, args...) {
		q = append(q, systemdQuote(a))
	}
	return fmt.Sprintf(`[Unit]
Description=agentbus %s
Wants=network-online.target
After=network-online.target

[Service]
ExecStart=%s
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
`, command, strings.Join(q, " "))
}

// systemdQuote quotes s as one word of ExecStart: inside double quotes a backslash and a quote are
// escaped, and systemd's own % and $ expansions are doubled away.
func systemdQuote(s string) string {
	s = strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`).Replace(s)
	return `"` + s + `"`
}

// taskXML is a Task Scheduler task that runs exe with args at user's logon, without administrator
// rights, with no time limit, restarting it when it fails.
func taskXML(command, user, exe string, args []string) []byte {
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
    <Description>agentbus %s</Description>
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
`, esc(command), esc(user), esc(user), esc(exe), esc(strings.Join(q, " "))))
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
