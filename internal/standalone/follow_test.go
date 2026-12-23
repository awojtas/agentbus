package standalone

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/internal/opencode"
)

func TestWaitForUpgrade(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "agentbus")
	if err := os.WriteFile(bin, []byte("v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	running, err := build(bin)
	if err != nil {
		t.Fatal(err)
	}

	// The same build, or none while an upgrade replaces it, isn't an upgrade.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	replaced := make(chan struct{})
	go func() {
		defer close(replaced)
		time.Sleep(20 * time.Millisecond)
		os.Remove(bin)
		time.Sleep(20 * time.Millisecond)
		os.WriteFile(bin, []byte("v1"), 0o755)
	}()
	if WaitForUpgrade(ctx, bin, running, 5*time.Millisecond) {
		t.Fatal("took the same build, or a missing one, for an upgrade")
	}
	// On a busy runner the put-back can come late, and would undo the upgrade written next.
	<-replaced

	if err := os.WriteFile(bin, []byte("v2"), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !WaitForUpgrade(ctx, bin, running, 5*time.Millisecond) {
		t.Fatal("missed an upgrade")
	}
}

// A copy that exists is moved aside rather than overwritten, as a running one must be on Windows,
// and what was moved aside is cleared on the next stage.
func TestStage(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "agentbus"), filepath.Join(dir, "bin", "agentbus-daemon.exe")
	for i, v := range []string{"v1", "v2", "v3"} {
		if err := os.WriteFile(from, []byte(v), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := stage(from, to); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(to); string(got) != v {
			t.Fatalf("staged %q, want %q", got, v)
		}
		aside, _ := filepath.Glob(to + ".old-*")
		if want := min(i, 1); len(aside) != want {
			t.Fatalf("after staging %s, %d moved aside, want %d", v, len(aside), want)
		}
	}
}

func TestRefreshPlugin(t *testing.T) {
	configHome(t)
	if path, err := refreshPlugin(); err != nil || path != "" {
		t.Fatalf("with no plugin installed: wrote %q, %v", path, err)
	}
	path, err := opencode.PluginPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("// an older build's plugin"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := refreshPlugin(); err != nil || got != path {
		t.Fatalf("over an older plugin: wrote %q, %v", got, err)
	}
	if got, _ := os.ReadFile(path); string(got) != string(opencode.Plugin) {
		t.Fatal("didn't write this build's plugin")
	}
	if got, err := refreshPlugin(); err != nil || got != "" {
		t.Fatalf("over this build's plugin: wrote %q, %v", got, err)
	}
}
