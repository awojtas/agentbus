//go:build !windows

package standalone

import (
	"os"
	"os/user"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestInstallServiceSystemd(t *testing.T) {
	home := configHome(t)
	var calls []string
	run = func(name string, args ...string) error {
		calls = append(calls, name+" "+strings.Join(args, " "))
		return nil
	}
	t.Cleanup(func() { run = runCommand })

	if ServiceCurrent("broker", []string{"--listen", ":7400"}) {
		t.Fatal("a service nobody installed is current")
	}
	path, err := InstallService("broker", []string{"--listen", ":7400"})
	if err != nil {
		t.Fatal(err)
	}
	if !ServiceCurrent("broker", []string{"--listen", ":7400"}) {
		t.Error("the service just installed isn't current")
	}
	if ServiceCurrent("broker", nil) {
		t.Error("the service is current for flags it wasn't installed with")
	}
	if want := filepath.Join(home, "systemd", "user", "agentbus-broker.service"); path != want {
		t.Fatalf("unit at %s, want %s", path, want)
	}
	unit, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(unit), `"broker" "--listen" ":7400" "--follow" "`) {
		t.Errorf("unit doesn't run the broker with its flags:\n%s", unit)
	}
	want := []string{
		"systemctl --user show-environment",
		"systemctl --user daemon-reload",
		"systemctl --user enable agentbus-broker.service",
		"systemctl --user restart agentbus-broker.service",
	}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("install ran %q, want %q", calls, want)
	}

	calls = nil
	if err := UninstallService("broker"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("unit still there: %v", err)
	}
	if ServiceCurrent("broker", []string{"--listen", ":7400"}) {
		t.Error("an uninstalled service is current")
	}
	want = []string{"systemctl --user disable --now agentbus-broker.service", "systemctl --user daemon-reload"}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("uninstall ran %q, want %q", calls, want)
	}

	calls = nil
	if err := UninstallService("broker"); err != nil || len(calls) != 0 {
		t.Fatalf("uninstalling again: %v, ran %q", err, calls)
	}
}

func TestStopsAtLogout(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		script string // loginctl's; none installed when empty
		stops  bool
	}{
		"off":     {`[ "$*" = "show-user ` + u.Uid + ` --property=Linger" ] && echo Linger=no`, true},
		"on":      {"echo Linger=yes", false},
		"fails":   {"echo Linger=no; exit 1", false},
		"missing": {"", false},
	} {
		t.Run(name, func(t *testing.T) {
			bin := t.TempDir()
			t.Setenv("PATH", bin)
			if tc.script != "" {
				if err := os.WriteFile(filepath.Join(bin, "loginctl"), []byte("#!/bin/sh\n"+tc.script+"\n"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			want := ""
			if tc.stops {
				want = u.Username
			}
			if got, stops := StopsAtLogout(); got != want || stops != tc.stops {
				t.Errorf("StopsAtLogout() = %q, %v; want %q, %v", got, stops, want, tc.stops)
			}
		})
	}
}
