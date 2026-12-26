package scripts

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// The install scripts, run as `curl | sh` and `irm | iex` run them, against a local server that
// serves a fake release: an install, an upgrade over a running binary, and an archive whose checksum
// doesn't match, which is refused and leaves the installed binary alone.
func TestInstallScript(t *testing.T) {
	arch := map[string]string{"amd64": "amd64", "arm64": "arm64"}[runtime.GOARCH]
	if arch == "" || (runtime.GOOS != "linux" && runtime.GOOS != "windows") {
		t.Skip("the release ships linux and windows, amd64 and arm64, only")
	}
	type shell struct {
		name string
		cmd  func(t *testing.T, script string) *exec.Cmd
	}
	var shells []shell
	exe := "agentbus"
	if runtime.GOOS == "windows" {
		exe += ".exe"
		// Windows PowerShell 5.1 is always there; PowerShell 7 is on the CI runners.
		for _, ps := range []string{"powershell", "pwsh"} {
			if _, err := exec.LookPath(ps); err != nil {
				if ps == "powershell" {
					t.Fatal("no powershell")
				}
				continue
			}
			shells = append(shells, shell{ps, func(_ *testing.T, script string) *exec.Cmd {
				// What `irm ... | iex` runs: the script's text, not a file.
				return exec.Command(ps, "-NoProfile", "-NonInteractive", "-Command",
					"$ErrorActionPreference = 'Stop'; Get-Content -Raw '"+script+"' | Invoke-Expression")
			}})
		}
	} else {
		shells = append(shells, shell{"sh", func(t *testing.T, script string) *exec.Cmd {
			cmd := exec.Command("sh")
			f, err := os.Open(script)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { f.Close() })
			cmd.Stdin = f // what `curl ... | sh` runs
			return cmd
		}})
	}
	script, err := filepath.Abs(map[string]string{"linux": "install.sh", "windows": "install.ps1"}[runtime.GOOS])
	if err != nil {
		t.Fatal(err)
	}

	rel := newFakeRelease(t, exe, arch)
	rel.add("v1.0.0", true)
	rel.add("v1.1.0", true)
	rel.add("v1.2.0", false)
	rel.latest = "v1.0.0"
	srv := httptest.NewServer(rel)
	t.Cleanup(srv.Close)

	for _, sh := range shells {
		t.Run(sh.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "bin dir") // a space, as in a Windows profile path
			bin := filepath.Join(dir, exe)
			install := func(version string) (string, error) {
				cmd := sh.cmd(t, script)
				cmd.Env = append(os.Environ(),
					"AGENTBUS_INSTALL_DIR="+dir,
					"AGENTBUS_RELEASES_URL="+srv.URL,
					"AGENTBUS_VERSION="+version)
				out, err := cmd.CombinedOutput()
				return string(out), err
			}
			installed := func() string {
				t.Helper()
				out, err := exec.Command(bin, "version").Output()
				if err != nil {
					t.Fatalf("%s version: %v", bin, err)
				}
				return strings.TrimSpace(string(out))
			}

			out, err := install("")
			if err != nil {
				t.Fatalf("install: %v\n%s", err, out)
			}
			if got := installed(); got != "v1.0.0" {
				t.Fatalf("after install, version %q\n%s", got, out)
			}
			if !strings.Contains(out, "v1.0.0") || !strings.Contains(out, "PATH") {
				t.Errorf("install should print the version and how to put %s on PATH:\n%s", dir, out)
			}

			// A running daemon holds the binary, which on Windows can't be overwritten.
			daemon := exec.Command(bin, "daemon")
			if err := daemon.Start(); err != nil {
				t.Fatal(err)
			}
			out, err = install("1.1.0")
			_ = daemon.Process.Kill()
			_ = daemon.Wait()
			if err != nil {
				t.Fatalf("upgrade: %v\n%s", err, out)
			}
			if got := installed(); got != "v1.1.0" {
				t.Fatalf("after upgrade, version %q\n%s", got, out)
			}
			if !strings.Contains(out, "restarts onto it") {
				t.Errorf("upgrade should say how to restart the daemon:\n%s", out)
			}

			before, err := os.ReadFile(bin)
			if err != nil {
				t.Fatal(err)
			}
			out, err = install("v1.2.0")
			if err == nil {
				t.Fatalf("an archive that doesn't match checksums.txt was installed:\n%s", out)
			}
			if !strings.Contains(strings.ToLower(out), "checksum") {
				t.Errorf("refusal should name the checksum:\n%s", out)
			}
			after, err := os.ReadFile(bin)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("a refused install changed %s (%v)", bin, err)
			}

			// With the daemon stopped, a run clears what earlier upgrades moved aside.
			if out, err := install(""); err != nil {
				t.Fatalf("reinstall: %v\n%s", err, out)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != exe {
				var names []string
				for _, e := range entries {
					names = append(names, e.Name())
				}
				t.Fatalf("%s holds %v, want only %s", dir, names, exe)
			}
		})
	}
}

// What the script says to run when its folder isn't on PATH must work for bash, which reads only the
// first of ~/.bash_profile, ~/.bash_login and ~/.profile that exists.
func TestInstallScriptPathAdvice(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skip("install.sh is for Linux on amd64 and arm64")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	rel := newFakeRelease(t, "agentbus", runtime.GOARCH)
	rel.add("v1.0.0", true)
	rel.latest = "v1.0.0"
	srv := httptest.NewServer(rel)
	t.Cleanup(srv.Close)

	for _, profiles := range [][]string{nil, {".profile"}, {".profile", ".bash_login"}, {".profile", ".bash_login", ".bash_profile"}} {
		t.Run(strings.Join(profiles, " "), func(t *testing.T) {
			home := t.TempDir()
			for _, p := range profiles {
				if err := os.WriteFile(filepath.Join(home, p), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			env := []string{"HOME=" + home, "PATH=" + os.Getenv("PATH"), "AGENTBUS_RELEASES_URL=" + srv.URL}
			install := exec.Command("sh", "install.sh")
			install.Env = env
			out, err := install.CombinedOutput()
			if err != nil {
				t.Fatalf("install: %v\n%s", err, out)
			}
			_, advice, ok := strings.Cut(string(out), "\n  echo ")
			if !ok {
				t.Fatalf("no command to put it on PATH:\n%s", out)
			}
			add := exec.Command(bash, "-c", "echo "+advice)
			add.Env = env
			if out, err := add.CombinedOutput(); err != nil {
				t.Fatalf("echo %s: %v\n%s", advice, err, out)
			}
			login := exec.Command(bash, "-lc", "command -v agentbus")
			login.Env = env
			got, _ := login.Output()
			if want := filepath.Join(home, ".local", "bin", "agentbus"); strings.TrimSpace(string(got)) != want {
				t.Errorf("a new login finds agentbus at %q, want %s, after:\necho %s", got, want, advice)
			}
		})
	}
}

// A provisioning script may have no HOME: with a folder given, the install needs none.
func TestInstallScriptWithoutHome(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skip("install.sh is for Linux on amd64 and arm64")
	}
	rel := newFakeRelease(t, "agentbus", runtime.GOARCH)
	rel.add("v1.0.0", true)
	rel.latest = "v1.0.0"
	srv := httptest.NewServer(rel)
	t.Cleanup(srv.Close)
	cmd := exec.Command("sh", "install.sh")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AGENTBUS_RELEASES_URL=" + srv.URL, "AGENTBUS_INSTALL_DIR=" + t.TempDir()}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install: %v\n%s", err, out)
	}
}

// fakeRelease serves what GitHub serves under /releases: /download/<tag>/<asset>, and
// /latest/download/<asset> for the latest tag.
type fakeRelease struct {
	mu     sync.Mutex
	assets map[string]map[string][]byte // tag, then asset name
	latest string
	exe    string
	arch   string
	t      *testing.T
	src    string
}

func newFakeRelease(t *testing.T, exe, arch string) *fakeRelease {
	src := t.TempDir()
	writeFile(t, filepath.Join(src, "go.mod"), "module standin\n")
	// Stands in for agentbus: prints the version it was built with, and as a daemon, keeps running.
	writeFile(t, filepath.Join(src, "main.go"), `package main

import (
	"fmt"
	"os"
	"time"
)

var version string

func main() {
	if len(os.Args) > 1 && os.Args[1] == "daemon" {
		time.Sleep(time.Minute)
		return
	}
	fmt.Println(version)
}
`)
	return &fakeRelease{assets: map[string]map[string][]byte{}, exe: exe, arch: arch, t: t, src: src}
}

// add builds a release, whose checksums.txt matches its archive only when good.
func (r *fakeRelease) add(tag string, good bool) {
	t := r.t
	bin := filepath.Join(t.TempDir(), r.exe)
	build := exec.Command("go", "build", "-ldflags=-X main.version="+tag, "-o", bin, ".")
	build.Dir = r.src
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOFLAGS=")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the stand-in: %v\n%s", err, b)
	}
	data, err := os.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{"LICENSE": []byte("license\n"), r.exe: data}
	var archive bytes.Buffer
	name := fmt.Sprintf("agentbus_%s_%s_%s", strings.TrimPrefix(tag, "v"), runtime.GOOS, r.arch)
	if runtime.GOOS == "windows" {
		name += ".zip"
		z := zip.NewWriter(&archive)
		for _, f := range []string{"LICENSE", r.exe} {
			w, err := z.Create(f)
			if err != nil {
				t.Fatal(err)
			}
			w.Write(files[f])
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
	} else {
		name += ".tar.gz"
		gz := gzip.NewWriter(&archive)
		tw := tar.NewWriter(gz)
		for _, f := range []string{"LICENSE", r.exe} {
			tw.WriteHeader(&tar.Header{Name: f, Mode: 0o755, Size: int64(len(files[f])), ModTime: time.Unix(0, 0)})
			tw.Write(files[f])
		}
		if err := errors.Join(tw.Close(), gz.Close()); err != nil {
			t.Fatal(err)
		}
	}
	sum := sha256.Sum256(archive.Bytes())
	if !good {
		sum[0] ^= 0xff
	}
	// The other platform's line, as on a real Release, so the script has to pick its own.
	other := fmt.Sprintf("agentbus_%s_linux_amd64.tar.gz", strings.TrimPrefix(tag, "v"))
	if runtime.GOOS == "linux" {
		other = fmt.Sprintf("agentbus_%s_windows_amd64.zip", strings.TrimPrefix(tag, "v"))
	}
	sums := fmt.Sprintf("%064x  %s\n%x  %s\n", 0, other, sum, name)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.assets[tag] = map[string][]byte{name: archive.Bytes(), "checksums.txt": []byte(sums)}
}

func (r *fakeRelease) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var tag, asset string
	if rest, ok := strings.CutPrefix(req.URL.Path, "/latest/download/"); ok {
		tag, asset = r.latest, rest
	} else if rest, ok := strings.CutPrefix(req.URL.Path, "/download/"); ok {
		tag, asset, _ = strings.Cut(rest, "/")
	}
	data, ok := r.assets[tag][asset]
	if !ok {
		http.NotFound(w, req)
		return
	}
	w.Write(data)
}
