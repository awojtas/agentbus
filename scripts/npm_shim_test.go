package scripts

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The npm shim, run as npm lays it out, against a stand-in for this platform's agentbus. Built
// with Go rather than written as a script, as Windows runs only a real .exe.
func TestNPMShim(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	nodeOS := map[string]string{"linux": "linux", "windows": "win32"}[runtime.GOOS]
	nodeArch := map[string]string{"amd64": "x64", "arm64": "arm64"}[runtime.GOARCH]
	if nodeOS == "" || nodeArch == "" {
		t.Skip("the package ships linux and win32, x64 and arm64, only")
	}
	shim, err := os.ReadFile("../npm/agentbus/bin/agentbus.js")
	if err != nil {
		t.Fatal(err)
	}

	pkg := filepath.Join(t.TempDir(), "node_modules", "@grainboxlimited", "agentbus")
	writeFile(t, filepath.Join(pkg, "bin", "agentbus.js"), string(shim))
	run := func(args ...string) (string, int) {
		t.Helper()
		out, err := exec.Command("node", append([]string{filepath.Join(pkg, "bin", "agentbus.js")}, args...)...).CombinedOutput()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return string(out), exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(out), 0
	}

	platform := nodeOS + "-" + nodeArch
	out, code := run("list")
	if code != 1 || !strings.Contains(out, "no binary for "+platform) {
		t.Fatalf("with no binary: exit %d, %q", code, out)
	}

	src := t.TempDir()
	writeFile(t, filepath.Join(src, "go.mod"), "module standin\n")
	writeFile(t, filepath.Join(src, "main.go"),
		"package main\n\nimport (\n\t\"fmt\"\n\t\"os\"\n\t\"strings\"\n)\n\n"+
			"func main() {\n\tfmt.Println(\"native \" + strings.Join(os.Args[1:], \" \"))\n\tos.Exit(3)\n}\n")
	exe := "agentbus"
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	build := exec.Command("go", "build", "-o", filepath.Join(pkg, platform, exe), ".")
	build.Dir = src
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOFLAGS=")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the stand-in: %v\n%s", err, b)
	}
	out, code = run("send", "now")
	if code != 3 || strings.TrimRight(out, "\r\n") != "native send now" {
		t.Fatalf("through the shim: exit %d, %q", code, out)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
