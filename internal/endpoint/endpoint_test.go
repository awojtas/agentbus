package endpoint

import (
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// testDir is short on purpose: a Unix socket path is limited to about 100 bytes on both platforms.
func testDir(t *testing.T) string {
	t.Helper()
	base, err := os.MkdirTemp("", "ab")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	return filepath.Join(base, "d")
}

var pong = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "pong") })

func serve(t *testing.T, ln net.Listener, h http.Handler) {
	t.Helper()
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
}

func get(t *testing.T, c *http.Client, url string) (int, string) {
	t.Helper()
	resp, err := c.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestListenServesClient(t *testing.T) {
	dir := testDir(t)
	ln, err := Listen(dir)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, ln, pong)
	c, base, err := Client(dir)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := get(t, c, base+"/ping"); code != 200 || body != "pong" {
		t.Fatalf("got %d %q", code, body)
	}
}

func TestListenRefusesLiveSocket(t *testing.T) {
	dir := testDir(t)
	ln, err := Listen(dir)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, ln, pong)
	if ln2, err := Listen(dir); err == nil {
		ln2.Close()
		t.Fatal("second Listen succeeded")
	}
	c, base, err := Client(dir)
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := get(t, c, base+"/ping"); code != 200 {
		t.Fatalf("first daemon stopped answering: %d", code)
	}
}

func TestListenRemovesStaleSocket(t *testing.T) {
	dir := testDir(t)
	if err := userOnlyDir(dir); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, socketName)
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	stale.Close()
	if _, err := os.Lstat(sock); err != nil {
		t.Fatalf("stale socket not left behind: %v", err)
	}
	ln, err := Listen(dir)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}

func TestLoopbackToken(t *testing.T) {
	dir := testDir(t)
	ln, token, err := ListenLoopback(dir)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, ln, RequireToken(token, pong))
	url := "http://" + ln.Addr().String() + "/ping"
	for _, tc := range []struct {
		name, auth string
		want       int
	}{
		{"right", "Bearer " + token, 200},
		{"wrong", "Bearer " + token[:len(token)-1] + "x", 401},
		{"missing", "", 401},
		{"bare token", token, 401},
	} {
		req, _ := http.NewRequest("GET", url, nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s token: got %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}
}

func TestClientFallsBackToLoopback(t *testing.T) {
	dir := testDir(t)
	ln, token, err := ListenLoopback(dir)
	if err != nil {
		t.Fatal(err)
	}
	serve(t, ln, RequireToken(token, pong))
	c, base, err := Client(dir)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := get(t, c, base+"/ping"); code != 200 || body != "pong" {
		t.Fatalf("got %d %q", code, body)
	}
}

func TestClosingLoopbackRemovesEndpoint(t *testing.T) {
	dir := testDir(t)
	ln, _, err := ListenLoopback(dir)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	if _, err := os.Stat(filepath.Join(dir, endpointName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("endpoint.json still there: %v", err)
	}
	if _, _, err := Client(dir); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("got %v, want ErrNotRunning", err)
	}
}

func TestClientNotRunning(t *testing.T) {
	if _, _, err := Client(testDir(t)); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("got %v, want ErrNotRunning", err)
	}
}

func TestReadEndpointRefusesNonLoopback(t *testing.T) {
	dir := testDir(t)
	if err := userOnlyDir(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, endpointName)
	for _, body := range []string{
		`{"url":"http://example.com:80","token":"t"}`,
		`{"url":"https://127.0.0.1:80","token":"t"}`,
		`{"url":"http://127.0.0.1:80","token":""}`,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readEndpoint(path); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}
