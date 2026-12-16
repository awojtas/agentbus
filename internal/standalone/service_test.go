package standalone

import (
	"bytes"
	"encoding/xml"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSystemdUnitQuotes(t *testing.T) {
	unit := systemdUnit("daemon", `/home/a b/bin/agent"bus`, "0123abcd", []string{"broker", "--listen", "100%:$PORT"})
	want := `ExecStart="/home/a b/bin/agent\"bus" "broker" "--listen" "100%%:$$PORT"`
	if !strings.Contains(unit, want+"\n") {
		t.Fatalf("unit lacks %q:\n%s", want, unit)
	}
	for _, line := range []string{"Restart=on-failure", "WantedBy=default.target"} {
		if !strings.Contains(unit, line) {
			t.Errorf("unit lacks %q", line)
		}
	}
}

func TestTaskXML(t *testing.T) {
	data := taskXML("daemon", `DESK\a&b`, `C:\Program Files\agentbus.exe`, "0123abcd",
		[]string{"daemon", "--log", `C:\Users\a b\AppData\Roaming\agentbus\agentbus-daemon.log`})
	var task struct {
		User    string `xml:"Principals>Principal>UserId"`
		Trigger string `xml:"Triggers>LogonTrigger>UserId"`
		Limit   string `xml:"Settings>ExecutionTimeLimit"`
		Command string `xml:"Actions>Exec>Command"`
		Args    string `xml:"Actions>Exec>Arguments"`
	}
	dec := xml.NewDecoder(bytes.NewReader(data))
	// The declaration says UTF-16, which utf16LE makes true when it is written.
	dec.CharsetReader = func(_ string, r io.Reader) (io.Reader, error) { return r, nil }
	if err := dec.Decode(&task); err != nil {
		t.Fatal(err)
	}
	if task.User != `DESK\a&b` || task.Trigger != task.User {
		t.Errorf("user %q, trigger %q", task.User, task.Trigger)
	}
	if task.Limit != "PT0S" {
		t.Errorf("time limit %q: Task Scheduler stops a task after 72 hours unless it is PT0S", task.Limit)
	}
	if task.Command != `C:\Program Files\agentbus.exe` {
		t.Errorf("command %q", task.Command)
	}
	if want := `daemon --log "C:\Users\a b\AppData\Roaming\agentbus\agentbus-daemon.log"`; task.Args != want {
		t.Errorf("arguments %q, want %q", task.Args, want)
	}
}

func TestWindowsQuote(t *testing.T) {
	for in, want := range map[string]string{
		"daemon":       "daemon",
		"":             `""`,
		`C:\a b\x.log`: `"C:\a b\x.log"`,
		`C:\a b\`:      `"C:\a b\\"`,
	} {
		if got := windowsQuote(in); got != want {
			t.Errorf("windowsQuote(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestOpenLogSetsABigLogAside(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	if err := os.WriteFile(path, make([]byte, maxLog+1), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if fi, err := os.Stat(path); err != nil || fi.Size() != 0 {
		t.Fatalf("log after opening: %v, %v", fi, err)
	}
	if fi, err := os.Stat(path + ".old"); err != nil || fi.Size() != maxLog+1 {
		t.Fatalf("old log: %v, %v", fi, err)
	}
}
