package claude

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// A pipe's name has no process ID in it, and a hook's parent is a shell.
func TestPIDOfAPipeIsItsServer(t *testing.T) {
	path, ln := listen(t)
	go ln.Accept()
	if got := PID(path, func() int { return -1 }); got != os.Getpid() {
		t.Errorf("PID(%q) = %d, want this process, %d", path, got, os.Getpid())
	}
}

func TestVouch(t *testing.T) {
	const pipe = `\\.\pipe\LOCAL\cc-msg-4e58285cda7f3c75862d71aae1b90f89`
	dir := t.TempDir()
	if key, err := Vouch(dir, pipe); key != "" || err != nil {
		t.Fatalf("without a sessions directory: %q, %v", key, err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	key, err := Vouch(dir, pipe)
	if err != nil {
		t.Fatal(err)
	}
	// The hash is the one Claude Code 2.1.356 gave this pipe's own key file.
	want := "*.b6e70d7f903c918dbbeba03f9f77370f87572c9e6d1e0d4c5bd71c67eeccc8bf.key"
	if ok, _ := filepath.Match(want, filepath.Base(key)); !ok {
		t.Errorf("key file %s, want %s", key, want)
	}
	first, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	var k map[string]string
	if err := json.Unmarshal(first, &k); err != nil || len(k["peerToken"]) != 32 || k["procStartFt"] == "" || k["pidDomain"] == "" {
		t.Errorf("key = %v, %v", k, err)
	}
	if _, err := Vouch(dir, pipe); err != nil {
		t.Fatal(err)
	}
	if again, _ := os.ReadFile(key); string(again) != string(first) {
		t.Error("a second Vouch changed the key")
	}
}
