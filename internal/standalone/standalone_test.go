package standalone

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

// configHome points the user's configuration directory at a temporary one, on every OS.
func configHome(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", d)
	t.Setenv("APPDATA", d)
	t.Setenv("HOME", d)
	t.Setenv("LOCALAPPDATA", d) // where a Windows task's copy of the binary goes
	return d
}

func TestJoinRoundTrip(t *testing.T) {
	j := Join{URL: "https://bus.example:7300", Token: strings.Repeat("ab", 32), Cert: strings.Repeat("cd", 32)}
	s := j.String()
	if !strings.HasPrefix(s, joinPrefix) {
		t.Fatalf("join token %q lacks %q", s, joinPrefix)
	}
	got, err := ParseJoin(" " + s + "\n")
	if err != nil {
		t.Fatal(err)
	}
	if got != j {
		t.Fatalf("got %+v, want %+v", got, j)
	}
}

func TestParseJoinRefuses(t *testing.T) {
	good := Join{URL: "https://bus.example:7300", Token: strings.Repeat("ab", 32), Cert: strings.Repeat("cd", 32)}
	for name, j := range map[string]Join{
		"http":       {URL: "http://bus.example:7300", Token: good.Token, Cert: good.Cert},
		"no host":    {URL: "https:///v1", Token: good.Token, Cert: good.Cert},
		"short":      {URL: good.URL, Token: "ab", Cert: good.Cert},
		"no cert":    {URL: good.URL, Token: good.Token},
		"not hex":    {URL: good.URL, Token: strings.Repeat("zz", 32), Cert: good.Cert},
		"query":      {URL: good.URL + "?x=1", Token: good.Token, Cert: good.Cert},
		"user in it": {URL: "https://u:p@bus.example", Token: good.Token, Cert: good.Cert},
	} {
		if _, err := ParseJoin(j.String()); err == nil {
			t.Errorf("%s: ParseJoin accepted %+v", name, j)
		}
	}
	for _, s := range []string{"", "agentbus1.", "agentbus1.!!!", "nope." + good.String()} {
		if _, err := ParseJoin(s); err == nil {
			t.Errorf("ParseJoin accepted %q", s)
		}
	}
}

// serveAt runs the broker on addr until the returned stop, or the test's end, and returns its join
// token.
func serveAt(t *testing.T, addr string) (Join, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ServeBroker(ctx, ln, slog.New(slog.NewTextHandler(io.Discard, nil)), broker.DefaultRetention)
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("ServeBroker: %v", err)
		}
	})
	t.Cleanup(stop)
	j, err := BrokerJoin("https://" + ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return j, stop
}

// serve runs the broker on a loopback port until the test ends and returns its join token.
func serve(t *testing.T) Join {
	t.Helper()
	j, _ := serveAt(t, "127.0.0.1:0")
	return j
}

func TestBrokerServesOnlyItsToken(t *testing.T) {
	configHome(t)
	j := serve(t)
	ctx := context.Background()

	if _, err := client.NewBroker(Client(j.Cert), j.URL, j.Token).Sessions(ctx); err != nil {
		t.Fatalf("with the join token: %v", err)
	}

	var we *wire.Error
	_, err := client.NewBroker(Client(j.Cert), j.URL, strings.Repeat("00", 32)).Sessions(ctx)
	if !errors.As(err, &we) || we.Code != wire.ErrUnauthorized {
		t.Fatalf("wrong token: got %v, want unauthorized", err)
	}
	_, err = client.NewBroker(Client(strings.Repeat("00", 32)), j.URL, j.Token).Sessions(ctx)
	if err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("wrong certificate: got %v, want a certificate refusal", err)
	}
	// An ordinary client, which checks the certificate against the system's roots, refuses it.
	if _, err := http.Get(j.URL + "/v1/sessions"); err == nil {
		t.Fatal("a client without the pin accepted the self-signed certificate")
	}
}

func TestBrokerKeepsItsKeys(t *testing.T) {
	configHome(t)
	a, err := BrokerJoin("https://bus.example:7300")
	if err != nil {
		t.Fatal(err)
	}
	b, err := BrokerJoin("https://bus.example:7300")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("join token changed between calls: %+v then %+v", a, b)
	}
	dir, err := Dir()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		for _, p := range []string{dir, filepath.Join(dir, brokerDir), filepath.Join(dir, brokerDir, keysFile)} {
			fi, err := os.Stat(p)
			if err != nil {
				t.Fatal(err)
			}
			if fi.Mode().Perm()&0o077 != 0 {
				t.Errorf("%s is mode %v, readable by others", p, fi.Mode().Perm())
			}
		}
	}
}

func TestDaemonConfigRoundTrip(t *testing.T) {
	configHome(t)
	if _, err := LoadDaemon(); !errors.Is(err, ErrNotJoined) {
		t.Fatalf("before joining: got %v, want ErrNotJoined", err)
	}
	want := DaemonConfig{Host: "ws1", Join: Join{URL: "https://bus.example:7300", Token: strings.Repeat("ab", 32), Cert: strings.Repeat("cd", 32)}}
	if err := SaveDaemon(want); err != nil {
		t.Fatal(err)
	}
	got, err := LoadDaemon()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if err := SaveDaemon(DaemonConfig{Host: "bad host", Join: want.Join}); err == nil {
		t.Fatal("SaveDaemon accepted a malformed host")
	}
}

func TestJoinChecksTheBroker(t *testing.T) {
	configHome(t)
	j := serve(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := Check(ctx, j); err != nil {
		t.Fatalf("Check with the right token: %v", err)
	}
	bad := j
	bad.Token = strings.Repeat("00", 32)
	if err := Check(ctx, bad); err == nil {
		t.Fatal("Check accepted a wrong token")
	}
}

// A broker brought up on a new machine from a backup and the old keys.pem, at the old address,
// serves the workstations with the token they already hold.
func TestRestoreOntoANewMachine(t *testing.T) {
	configHome(t)
	ctx := context.Background()
	j, stop := serveAt(t, "127.0.0.1:0")
	workstation := client.NewBroker(Client(j.Cert), j.URL, j.Token)
	if err := workstation.Sync(ctx, "ws1", []wire.Report{
		{ID: "a", Title: "alice", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "b", Title: "bob", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	}); err != nil {
		t.Fatal(err)
	}
	sent, err := workstation.Send(ctx, wire.Post{ID: "m1", From: "a", To: "bob", Kind: wire.KindMessage, Text: "before the move"})
	if err != nil {
		t.Fatal(err)
	}
	copied := filepath.Join(t.TempDir(), "copy.db")
	_, keysPath, _, err := BackupBroker(ctx, copied)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	files := map[string][]byte{}
	for name, from := range map[string]string{dbFile: copied, keysFile: keysPath} {
		if files[name], err = os.ReadFile(from); err != nil {
			t.Fatal(err)
		}
	}

	configHome(t) // the new machine
	base, err := Dir()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, brokerDir)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	restored, _ := serveAt(t, strings.TrimPrefix(j.URL, "https://"))
	if restored != j {
		t.Error("the restored broker's join token isn't the original")
	}

	workstation = client.NewBroker(Client(j.Cert), j.URL, j.Token)
	view, _, err := workstation.Thread(ctx, sent.Thread, 10, "")
	if err != nil {
		t.Fatalf("reading the old thread with the original token: %v", err)
	}
	if len(view.Messages) != 1 || view.Messages[0].Text != "before the move" {
		t.Fatalf("the old thread holds %+v", view.Messages)
	}
}
