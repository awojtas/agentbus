package standalone

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"unicode/utf16"
)

func TestInstallServiceTask(t *testing.T) {
	configHome(t)
	var calls []string
	var task string
	run = func(name string, args ...string) error {
		calls = append(calls, name+" "+strings.Join(args, " "))
		if len(args) > 4 && args[0] == "/Create" {
			data, err := os.ReadFile(args[4])
			if err != nil {
				return err
			}
			u := make([]uint16, len(data)/2)
			for i := range u {
				u[i] = uint16(data[2*i]) | uint16(data[2*i+1])<<8
			}
			task = string(utf16.Decode(u))
		}
		return nil
	}
	t.Cleanup(func() { run = runCommand })

	if ServiceCurrent("daemon", nil) {
		t.Fatal("a service nobody installed is current")
	}
	name, err := InstallService("daemon", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !ServiceCurrent("daemon", nil) || ServiceCurrent("daemon", []string{"--log", "x"}) {
		t.Error("ServiceCurrent doesn't match the task just installed")
	}
	if name != "agentbus-daemon" {
		t.Fatalf("task %q", name)
	}
	if len(calls) != 3 || !strings.HasPrefix(calls[1], "schtasks /Create /TN agentbus-daemon /XML ") ||
		calls[2] != "schtasks /Run /TN agentbus-daemon" {
		t.Fatalf("install ran %q", calls)
	}
	if !strings.HasPrefix(task, "\ufeff<?xml") || !strings.Contains(task, "<Arguments>daemon --follow ") || !strings.Contains(task, `agentbus\service\agentbus-daemon.exe</Command>`) {
		t.Fatalf("task XML:\n%s", task)
	}

	calls = nil
	if err := UninstallService("daemon"); err != nil {
		t.Fatal(err)
	}
	want := []string{"schtasks /Query /TN agentbus-daemon", "schtasks /End /TN agentbus-daemon", "schtasks /Delete /TN agentbus-daemon /F"}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("uninstall ran %q, want %q", calls, want)
	}
	if ServiceCurrent("daemon", nil) {
		t.Error("an uninstalled task is current")
	}

	calls = nil
	run = func(name string, args ...string) error {
		calls = append(calls, name+" "+strings.Join(args, " "))
		return errors.New("not found")
	}
	if err := UninstallService("daemon"); err != nil || len(calls) != 1 {
		t.Fatalf("uninstalling what isn't there: %v, ran %q", err, calls)
	}
}
