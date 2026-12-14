//go:build unix

package endpoint

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDirIsUserOnly(t *testing.T) {
	dir := testDir(t)
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	ln, err := Listen(dir)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o700 {
		t.Fatalf("mode %o, want 0700", fi.Mode().Perm())
	}
}

func TestListenRefusesSymlinkDir(t *testing.T) {
	dir := testDir(t)
	target := filepath.Join(filepath.Dir(dir), "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, dir); err != nil {
		t.Fatal(err)
	}
	if ln, err := Listen(dir); err == nil {
		ln.Close()
		t.Fatal("Listen accepted a symlinked directory")
	}
}

func TestEndpointFileIsUserOnly(t *testing.T) {
	dir := testDir(t)
	ln, _, err := ListenLoopback(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	fi, err := os.Stat(filepath.Join(dir, endpointName))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		t.Fatalf("endpoint.json mode %o", fi.Mode().Perm())
	}
}

func TestClientReportsABlockedSocket(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root connects whatever the socket's mode")
	}
	dir := testDir(t)
	ln, err := Listen(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	// Connecting needs write permission on the socket, so a mode of 0 refuses it as a sandbox does.
	if err := os.Chmod(filepath.Join(dir, socketName), 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Client(dir); !errors.Is(err, ErrBlocked) {
		t.Fatalf("Client = %v, want ErrBlocked", err)
	}
}
