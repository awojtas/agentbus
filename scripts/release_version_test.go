package scripts

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// The release build's -ldflags, as build-release.sh writes them, set what agentbus version prints.
func TestReleaseVersion(t *testing.T) {
	script, err := os.ReadFile("build-release.sh")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`-ldflags="([^"]*)"`).FindSubmatch(script)
	if m == nil {
		t.Fatal("build-release.sh passes no -ldflags")
	}
	const tag = "v9.8.7"
	ldflags := strings.ReplaceAll(string(m[1]), "$version", tag)
	exe := filepath.Join(t.TempDir(), "agentbus")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	build := exec.Command("go", "build", "-ldflags="+ldflags, "-o", exe, "../cmd/agentbus")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building with %q: %v\n%s", ldflags, err, b)
	}
	out, err := exec.Command(exe, "version").Output()
	if f := strings.Fields(string(out)); err != nil || len(f) == 0 || f[0] != tag {
		t.Fatalf("agentbus version = %q, %v; want %s", out, err, tag)
	}
}
