package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	cc "github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/release"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const idVar = "AGENTBUS_TEST_ID"

// shortDir is a temporary directory with a short path: a Unix socket's path is limited to about
// 100 bytes, and t.TempDir's can be longer.
func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("", "ab")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

var uuid = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// claudeSock is a messaging socket as Claude Code's own is on this platform: a named pipe on
// Windows, a Unix socket elsewhere.
func claudeSock(t *testing.T) string {
	if runtime.GOOS == "windows" {
		return cc.ReceiptPath("")
	}
	return filepath.Join(shortDir(t), "cc.sock")
}

// fakeClaude stands in for a Claude Code session: it listens on a messaging socket, keeps
// sessions/<pid>.json, and answers each message with the receipts it is set to send.
type fakeClaude struct {
	t      *testing.T
	sock   string
	record string
	got    chan []map[string]any

	mu       sync.Mutex
	receipts []string
	// from and id are the last message's receipt socket and ID.
	from, id string
}

// shortReceiptWait is claudeReceiptWait in tests, most of which send no receipt and so wait it out.
const shortReceiptWait = 300 * time.Millisecond

func init() { claudeReceiptWait = shortReceiptWait }

// longReceiptWait gives a receipt all the time it needs on a loaded machine. A test whose first
// receipt matters calls it before starting a daemon.
func longReceiptWait(t *testing.T) {
	claudeReceiptWait = time.Minute
	t.Cleanup(func() { claudeReceiptWait = shortReceiptWait })
}

func newFakeClaude(t *testing.T, claudeDir string) *fakeClaude {
	f := &fakeClaude{
		t:      t,
		sock:   claudeSock(t),
		record: filepath.Join(claudeDir, "sessions", strconv.Itoa(os.Getpid())+".json"),
		got:    make(chan []map[string]any, 10),
	}
	if err := os.MkdirAll(filepath.Dir(f.record), 0o700); err != nil {
		t.Fatal(err)
	}
	f.setStatus("idle")
	ln, err := cc.Listen(f.sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	return f
}

// claudeDir is Claude Code's configuration folder.
func (h *harness) claudeDir() string { return filepath.Dir(filepath.Dir(h.claude.record)) }

func (f *fakeClaude) setStatus(st string) {
	data, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "status": st, "messagingSocketPath": f.sock})
	if err := os.WriteFile(f.record, data, 0o600); err != nil {
		f.t.Error(err)
	}
	f.writeKey()
}

// writeKey keeps the pipe's key beside the session's record, for the process the record is of. A
// socket file has none.
func (f *fakeClaude) writeKey() {
	key, err := cc.Vouch(filepath.Dir(filepath.Dir(f.record)), f.sock)
	if err != nil || key == "" {
		if err != nil {
			f.t.Error(err)
		}
		return
	}
	data, err := os.ReadFile(key)
	if err != nil {
		f.t.Error(err)
		return
	}
	_, hash, _ := strings.Cut(filepath.Base(key), ".")
	if err := os.WriteFile(strings.TrimSuffix(f.record, "json")+hash, data, 0o600); err != nil {
		f.t.Error(err)
	}
}

// end makes the session's record name another socket, as when its process has gone to another session.
func (f *fakeClaude) end() {
	data, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "status": "idle", "messagingSocketPath": f.sock + ".other"})
	if err := os.WriteFile(f.record, data, 0o600); err != nil {
		f.t.Error(err)
	}
}

func (f *fakeClaude) answerWith(statuses ...string) {
	f.mu.Lock()
	f.receipts = statuses
	f.mu.Unlock()
}

func (f *fakeClaude) serve(conn cc.Conn) {
	var lines []map[string]any
	sc := bufio.NewScanner(conn)
	// Not to the end: the daemon holds a named pipe open, as Claude Code does.
	for len(lines) < 2 && sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			f.t.Errorf("not JSON: %q", sc.Text())
		}
		lines = append(lines, m)
	}
	if cc.IsPipe(f.sock) {
		// Claude Code closes a pipe itself only to refuse the message.
		go func() {
			defer conn.Close()
			io.Copy(io.Discard, conn)
		}()
	} else {
		conn.Close()
	}
	if len(lines) != 2 {
		f.got <- lines
		return
	}
	// Before got, since a test that has the message may send a receipt for it at once.
	f.mu.Lock()
	receipts := f.receipts
	f.from, _ = lines[1]["from"].(string)
	f.id, _ = lines[1]["msg_id"].(string)
	f.mu.Unlock()
	f.got <- lines
	for _, st := range receipts {
		f.receipt(st)
	}
}

// receipt sends a receipt for the last message, and returns once the daemon has read it.
func (f *fakeClaude) receipt(st string) {
	f.mu.Lock()
	from, id := f.from, f.id
	f.mu.Unlock()
	c, err := cc.Dial(context.Background(), strings.TrimPrefix(from, "uds:"))
	if err != nil {
		f.t.Errorf("dial the receipt socket %q: %v", from, err)
		return
	}
	defer c.Close()
	control := map[string]any{"type": "control", "action": "peer_message_status",
		"status": st, "reason": "because " + st, "msgV": 1}
	// Claude Code names the message a receipt is for only when its ID is a UUID.
	if uuid.MatchString(id) {
		control["orig_msg_id"] = id
	}
	json.NewEncoder(c).Encode(control)
	if p, ok := c.(*os.File); ok {
		// A pipe has no half-close. Sync returns once the daemon has taken the bytes, and the pause
		// lets it act on them.
		p.Sync()
		time.Sleep(50 * time.Millisecond)
		return
	}
	c.(interface{ CloseWrite() error }).CloseWrite()
	io.Copy(io.Discard, c)
}

type harness struct {
	cl *client.Client
	// hc and base reach the daemon's local API directly, for routes the client package doesn't call.
	hc     *http.Client
	base   string
	dir    string
	claude *fakeClaude
	store  *broker.Store
	bus    *client.Broker

	// stop stops the daemon and waits for it to return; restart then starts another on the same
	// directory and broker.
	stop, restart func()
}

func start(t *testing.T) *harness {
	t.Helper()
	return startWith(t, nil)
}

// startWith starts a daemon whose config discover, when not nil, lists the host's own sessions.
func startWith(t *testing.T, discover func(context.Context) ([]wire.Registration, error)) *harness {
	t.Helper()
	return startFronted(t, discover, nil)
}

// startFronted starts a daemon as startWith does, with front, when not nil, in front of the broker.
func startFronted(t *testing.T, discover func(context.Context) ([]wire.Registration, error), front func(http.Handler) http.Handler) *harness {
	t.Helper()
	// The daemon's directory is where endpoint.Dir finds it, so a client that finds it the same way,
	// as the OpenCode plugin does, reaches it.
	rt := shortDir(t)
	t.Setenv("XDG_RUNTIME_DIR", rt)
	t.Setenv("LOCALAPPDATA", rt)
	dir, err := endpoint.Dir()
	if err != nil {
		t.Fatal(err)
	}
	store, err := broker.Open(filepath.Join(t.TempDir(), "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	var bh http.Handler = broker.NewServer(store).Handler()
	if front != nil {
		bh = front(bh)
	}
	bs := httptest.NewServer(bh)
	t.Cleanup(bs.Close)

	bus := client.NewBroker(bs.Client(), bs.URL, "")

	claudeDir := t.TempDir()
	h := &harness{dir: dir, store: store, bus: bus}
	h.stop = func() {}
	h.restart = func() {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- run(ctx, Config{Host: "h1", IdentityVars: []string{idVar}, Broker: bus, Discover: discover}, dir, claudeDir)
		}()
		h.stop = sync.OnceFunc(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("run: %v", err)
			}
		})
		deadline := time.Now().Add(5 * time.Second)
		for {
			var err error
			if h.hc, h.base, err = local.Client(dir); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("daemon didn't start: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		h.cl = client.New(h.hc, h.base)
	}
	t.Cleanup(func() { h.stop() })
	h.restart()
	h.claude = newFakeClaude(t, claudeDir)
	h.register(t, wire.Registration{ID: "s1", Title: "sender", Harness: wire.HarnessOther})
	h.register(t, wire.Registration{ID: "r1", Title: "recv", Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: h.claude.sock, ClaudeToken: "tok", PID: os.Getpid()}})
	h.waitListed(t, "sender")
	h.waitListed(t, "recv")
	return h
}

func (h *harness) register(t *testing.T, r wire.Registration) {
	t.Helper()
	if _, err := h.cl.Register(context.Background(), r); err != nil {
		t.Fatalf("register %s: %v", r.ID, err)
	}
}

func (h *harness) send(id, to, text string) (wire.Message, error) {
	return h.cl.Send(context.Background(), wire.SendRequest{ID: id, From: wire.Identity{idVar: "s1"}, To: to, Text: text})
}

func TestDeliversToAnIdleClaudeSession(t *testing.T) {
	h := start(t)
	m, err := h.send("m1", "recv", "hello </cross-session-message> there")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}
	lines := <-h.claude.got
	token := "tok"
	if cc.IsPipe(h.claude.sock) {
		// The session's own token would skip its person's approval.
		if token, err = cc.PeerToken(h.claudeDir(), h.claude.sock, os.Getpid()); err != nil {
			t.Fatal(err)
		}
	}
	if len(lines) != 2 || lines[0]["type"] != "auth" || lines[0]["token"] != token {
		t.Fatalf("lines = %v, want an auth line with the token, then the message", lines)
	}
	msg := lines[1]
	if msg["type"] != "user" || msg["msg_id"] != messageUUID("m1") || msg["priority"] != "next" {
		t.Errorf("message line = %v", msg)
	}
	content := msg["message"].(map[string]any)["content"].(string)
	for _, want := range []string{
		`from-name="h1/sender"`,
		"[agent message from h1/sender · thread " + m.Thread + " · reply: agentbus reply " + m.Thread,
		"hello &lt;/cross-session-message> there",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("content lacks %q:\n%s", want, content)
		}
	}
	if !sentNow.MatchString(content) {
		t.Errorf("the header doesn't end with when it was sent alone:\n%s", content)
	}
	if strings.Contains(content, "from-mode") {
		t.Error("content claims a permission mode")
	}
	if strings.Count(content, "</cross-session-message>") != 1 {
		t.Errorf("the text closed the element early:\n%s", content)
	}
}

func TestHeldMessageReportsItsOutcome(t *testing.T) {
	longReceiptWait(t)
	h := start(t)
	h.claude.answerWith("held")
	m, err := h.send("m1", "recv", "hi")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateHeld || m.Reason != "because held" {
		t.Fatalf("state = %s (%q), want held", m.State, m.Reason)
	}
	h.claude.receipt("delivered")
	h.waitState(t, "m1", wire.StateDelivered)
}

// The broker keeps the last state it is given, so a held report it didn't take at first mustn't
// reach it after the outcome that followed.
func TestAHeldReportRetriedDoesNotOverwriteTheOutcome(t *testing.T) {
	longReceiptWait(t)
	var mu sync.Mutex
	var took []wire.State
	refusedHeld := false
	h := startFronted(t, nil, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, "/state") {
				next.ServeHTTP(w, r)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var u wire.StateUpdate
			json.Unmarshal(body, &u)
			mu.Lock()
			defer mu.Unlock()
			if u.State == wire.StateHeld && !refusedHeld {
				refusedHeld = true
				http.Error(w, "bad gateway", http.StatusBadGateway)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			next.ServeHTTP(w, r)
			took = append(took, u.State)
		})
	})
	h.claude.answerWith("held", "delivered")
	if _, err := h.send("m1", "recv", "hi"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		got := slices.Clone(took)
		mu.Unlock()
		if len(got) == 2 {
			if want := []wire.State{wire.StateHeld, wire.StateDelivered}; !slices.Equal(got, want) {
				t.Fatalf("the broker took %v, want %v", got, want)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the broker took %v, want two reports", got)
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.waitState(t, "m1", wire.StateDelivered)
}

// The session's owner can answer before the delivery that was held has reported that it was.
func TestAReceiptThatOvertakesItsDeliveryIsReportedAfterIt(t *testing.T) {
	took := make(chan wire.State, 2)
	bs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var u wire.StateUpdate
		json.NewDecoder(r.Body).Decode(&u)
		took <- u.State
		w.WriteHeader(http.StatusNoContent)
	}))
	defer bs.Close()
	d, _ := bareDaemon(t)
	d.reportCtx, d.cfg.Broker = context.Background(), client.NewBroker(bs.Client(), bs.URL, "")
	d.seen["m1"] = time.Time{}
	d.lateReceipt("m1", wire.StateDelivered, "")
	d.delivered("m1", wire.StateHeld, "")
	d.reporting.Wait()
	if first, second := <-took, <-took; first != wire.StateHeld || second != wire.StateDelivered {
		t.Fatalf("the broker took %s then %s, want held then delivered", first, second)
	}
}

func TestDeniedMessageFails(t *testing.T) {
	longReceiptWait(t)
	h := start(t)
	h.claude.answerWith("held", "denied")
	if _, err := h.send("m1", "recv", "hi"); err != nil {
		t.Fatal(err)
	}
	got := h.waitState(t, "m1", wire.StateFailed)
	if got.Reason != "because denied" {
		t.Errorf("reason = %q", got.Reason)
	}
}

func TestWaitsForABusySessionToBeIdle(t *testing.T) {
	h := start(t)
	h.claude.setStatus("busy")
	sent := make(chan wire.Message, 1)
	go func() {
		m, err := h.send("m1", "recv", "hi")
		if err != nil {
			t.Error(err)
		}
		sent <- m
	}()
	select {
	case lines := <-h.claude.got:
		t.Fatalf("delivered to a busy session: %v", lines)
	case <-time.After(2 * idlePoll):
	}
	h.claude.setStatus("idle")
	if m := <-sent; m.State != wire.StateDelivered {
		t.Fatalf("state = %s, want delivered", m.State)
	}
}

// The sessions list says a busy session is stopped on a person's answer, and stops saying so.
func TestAWaitingSessionIsListedAsWaiting(t *testing.T) {
	old := syncEvery
	syncEvery = 50 * time.Millisecond
	t.Cleanup(func() { syncEvery = old })
	h := start(t)
	for _, want := range []bool{true, false} {
		h.claude.setStatus(map[bool]string{true: "waiting", false: "busy"}[want])
		deadline := time.Now().Add(5 * time.Second)
		for {
			sessions, err := h.cl.Sessions(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if slices.ContainsFunc(sessions, func(s wire.Session) bool {
				return s.Harness == wire.HarnessClaude && s.Status == wire.StatusBusy && s.Waiting == want
			}) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("no busy session is listed with waiting %t: %+v", want, sessions)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestEndedSessionIsNoLongerListed(t *testing.T) {
	h := start(t)
	h.register(t, wire.Registration{ID: "r2", Title: "ended", Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: "/nonexistent.sock", PID: 1 << 30}})
	_, err := h.send("m1", "ended", "hi")
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrUnknownTo {
		t.Fatalf("send = %v, want unknown_recipient", err)
	}
	sessions, err := h.cl.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if s.ID == "r2" && s.Status != wire.StatusGone {
			t.Fatalf("the ended session is listed as %s", s.Status)
		}
	}
}

func TestUnregisteredSenderIsRefused(t *testing.T) {
	h := start(t)
	_, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m1", From: wire.Identity{idVar: "nobody"}, To: "recv", Text: "hi"})
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrUnknownSender {
		t.Fatalf("send = %v, want unknown_sender", err)
	}
}

func TestRegistrationSurvivesARestart(t *testing.T) {
	dir := shortDir(t)
	r, err := loadRegistry(filepath.Join(dir, "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	reg := session{Broker: "b", Start: "then", Registration: wire.Registration{ID: "a", Title: "t", Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: "/s", PID: 7}}}
	if err := r.put(reg, reg.Title); err != nil {
		t.Fatal(err)
	}
	again, err := loadRegistry(filepath.Join(dir, "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := again.get("a"); !ok || !reflect.DeepEqual(got, reg) {
		t.Fatalf("reloaded = %+v, %v", got, ok)
	}
}

func TestUnreadableRegistryStartsEmpty(t *testing.T) {
	// A directory in the file's place can't be read on Linux or Windows.
	path := filepath.Join(t.TempDir(), "registry.json")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	r, err := loadRegistry(path)
	if err == nil {
		t.Fatal("loadRegistry returned no error for an unreadable file")
	}
	if r == nil {
		t.Fatal("loadRegistry returned no registry with its error")
	}
	if got := r.all(); len(got) != 0 {
		t.Fatalf("all() = %v, want empty", got)
	}
}

// reportTo builds a daemon whose broker answers each delivery-result report with answer(attempt),
// and returns it with what stops it, what ends the time a stopping daemon has to report, and a
// channel that receives each attempt's number.
func reportTo(t *testing.T, answer func(attempt int, w http.ResponseWriter)) (d *daemon, stop, giveUp context.CancelFunc, attempts chan int) {
	t.Helper()
	attempts = make(chan int, 100)
	var n int
	var mu sync.Mutex
	bs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n++
		i := n
		mu.Unlock()
		answer(i, w)
		attempts <- i
	}))
	t.Cleanup(bs.Close)
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	reportCtx, giveUp := context.WithCancel(context.Background())
	t.Cleanup(giveUp)
	d = &daemon{
		ctx: ctx, reportCtx: reportCtx, cfg: Config{Broker: client.NewBroker(bs.Client(), bs.URL, "")},
		log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		seen:          map[string]time.Time{},
		reports:       map[string][]wire.StateUpdate{},
		early:         map[string][]wire.StateUpdate{},
		handed:        &handed{path: filepath.Join(t.TempDir(), "handed.json"), m: map[string]handover{}},
		reportBackoff: time.Millisecond, reportBackoffMax: 5 * time.Millisecond,
	}
	return d, stop, giveUp, attempts
}

// A proxy answering 502 while the broker restarts, or the broker's own internal error, isn't a
// refusal: report keeps trying until the result lands.
func TestReportRetriesUntilTheBrokerTakesIt(t *testing.T) {
	const failures = 30
	d, _, _, attempts := reportTo(t, func(i int, w http.ResponseWriter) {
		switch {
		case i <= failures/2:
			http.Error(w, "bad gateway", http.StatusBadGateway)
		case i <= failures:
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrInternal, Message: "internal error"})
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	d.delivered("m1", wire.StateDelivered, "")
	deadline := time.After(10 * time.Second)
	for {
		select {
		case i := <-attempts:
			if i == failures+1 {
				select {
				case extra := <-attempts:
					t.Fatalf("attempt %d after the broker took the result", extra)
				case <-time.After(50 * time.Millisecond):
				}
				return
			}
		case <-deadline:
			t.Fatal("the result never reached the broker")
		}
	}
}

func TestReportStopsWhenTheBrokerRefuses(t *testing.T) {
	d, _, _, attempts := reportTo(t, func(_ int, w http.ResponseWriter) {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrNotFound, Message: "no such message"})
	})
	d.delivered("m1", wire.StateDelivered, "")
	<-attempts
	select {
	case i := <-attempts:
		t.Fatalf("attempt %d after the broker refused", i)
	case <-time.After(50 * time.Millisecond):
	}
}

// A daemon that is stopping goes on trying, and at once however long it was backing off for, until
// its time to report runs out.
func TestReportOutlivesTheDaemonUntilItsTimeIsUp(t *testing.T) {
	d, stop, giveUp, attempts := reportTo(t, func(_ int, w http.ResponseWriter) {
		http.Error(w, "bad gateway", http.StatusBadGateway)
	})
	d.reportBackoff, d.reportBackoffMax = time.Hour, time.Hour
	d.delivered("m1", wire.StateDelivered, "")
	<-attempts
	stop()
	select {
	case <-attempts:
	case <-time.After(5 * time.Second):
		t.Fatal("no attempt once the daemon was stopping")
	}
	giveUp()
	d.finishReports()
	select {
	case i := <-attempts:
		t.Fatalf("attempt %d after the time to report ran out", i)
	case <-time.After(50 * time.Millisecond):
	}
	d.delivered("m2", wire.StateDelivered, "")
	select {
	case i := <-attempts:
		t.Fatalf("attempt %d for a result that came after the daemon finished reporting", i)
	case <-time.After(50 * time.Millisecond):
	}
}

// shortStop shortens how long a stopping daemon has. A test calls it before starting one.
func shortStop(t *testing.T) {
	old := stopWait
	stopWait = time.Second
	t.Cleanup(func() { stopWait = old })
}

// state is message id's state at the broker, and its reason.
func (h *harness) state(t *testing.T, id string) (wire.State, string) {
	t.Helper()
	msgs, err := h.bus.Inbox(context.Background(), wire.Lookup{Session: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if m.ID == id {
			return m.State, m.Reason
		}
	}
	t.Fatalf("the broker has no message %s", id)
	return "", ""
}

// gotOnly fails unless the next message the fake session gets is id. Messages come in order, so an
// earlier one given to it again would come first.
func (h *harness) gotOnly(t *testing.T, id string) {
	t.Helper()
	select {
	case lines := <-h.claude.got:
		if len(lines) != 2 || lines[1]["msg_id"] != messageUUID(id) {
			t.Fatalf("the session got %v, want %s", lines, id)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the session never got %s", id)
	}
}

// Claude Code sends no receipt for an ordinary delivery, so a stop mustn't take its silence so far
// for a message that may not have arrived.
func TestRestartInTheReceiptWaitDeliversOnce(t *testing.T) {
	claudeReceiptWait = time.Second
	t.Cleanup(func() { claudeReceiptWait = shortReceiptWait })
	h := start(t)
	sent := h.sendAsync(t, "m1", "recv", "hi")
	h.gotOnly(t, "m1")
	h.stop()
	if st, reason := h.state(t, "m1"); st != wire.StateDelivered {
		t.Fatalf("state between daemons = %s (%s), want delivered", st, reason)
	}
	if m := <-sent; m.State != wire.StateDelivered {
		t.Errorf("send answered %s, want delivered", m.State)
	}

	h.restart()
	h.waitListed(t, "recv")
	if _, err := h.send("m2", "recv", "again"); err != nil {
		t.Fatal(err)
	}
	h.gotOnly(t, "m2")
}

func TestReceiptThatComesAsTheDaemonStopsIsReported(t *testing.T) {
	for receipt, want := range map[string]wire.State{"held": wire.StateHeld, "denied": wire.StateFailed} {
		t.Run(receipt, func(t *testing.T) {
			longReceiptWait(t)
			h := start(t)
			h.queue(t, "m1", "recv")
			h.gotOnly(t, "m1")
			stopped := make(chan struct{})
			go func() {
				h.stop()
				close(stopped)
			}()
			// A stopping daemon closes its local API first.
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				if _, _, err := local.Client(h.dir); err != nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the daemon never began to stop")
				}
			}
			h.claude.receipt(receipt)
			<-stopped
			if st, reason := h.state(t, "m1"); st != want || reason != "because "+receipt {
				t.Errorf("state = %s (%s), want %s", st, reason, want)
			}
		})
	}
}

// A receipt wait longer than a stopping daemon has is given up in time to say so.
func TestStopIsBoundedInTheReceiptWait(t *testing.T) {
	shortStop(t)
	longReceiptWait(t)
	h := start(t)
	h.queue(t, "m1", "recv")
	h.gotOnly(t, "m1")
	began := time.Now()
	h.stop()
	if took := time.Since(began); took > stopWait+2*time.Second {
		t.Fatalf("stopping took %s, want about %s at most", took, stopWait)
	}
	h.restart()
	h.waitState(t, "m1", wire.StateUnconfirmed)
}

func TestStopBeforeDeliveringLeavesTheMessageQueued(t *testing.T) {
	h := start(t)
	h.claude.setStatus("busy")
	sent := make(chan error, 1)
	go func() {
		_, err := h.bus.Send(context.Background(), wire.Post{ID: "m1", From: "s1", To: "recv", Text: "hi"})
		sent <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		msgs, _, err := h.bus.Pending(context.Background(), "h1", "")
		if err != nil {
			t.Fatal(err)
		}
		if len(msgs) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the message never reached the broker")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Long enough for the daemon to take it and be waiting for the session.
	time.Sleep(200 * time.Millisecond)
	h.stop()
	if st, reason := h.state(t, "m1"); st != wire.StateQueued {
		t.Fatalf("state between daemons = %s (%s), want queued", st, reason)
	}
	h.claude.setStatus("idle")
	h.restart()
	h.gotOnly(t, "m1")
	h.waitState(t, "m1", wire.StateDelivered)
	if err := <-sent; err != nil {
		t.Error(err)
	}
}

func TestStopIsBoundedWhenTheBrokerDoesntAnswer(t *testing.T) {
	shortStop(t)
	reporting := make(chan struct{}, 10)
	h := startFronted(t, nil, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, "/state") {
				next.ServeHTTP(w, r)
				return
			}
			io.Copy(io.Discard, r.Body)
			reporting <- struct{}{}
			<-r.Context().Done()
		})
	})
	// The send waits on the result too, so this also bounds shutting the local API down.
	ctx, giveUp := context.WithCancel(context.Background())
	defer giveUp()
	go h.cl.Send(ctx, wire.SendRequest{ID: "m1", From: wire.Identity{idVar: "s1"}, To: "recv", Text: "hi"})
	<-reporting
	began := time.Now()
	h.stop()
	if took := time.Since(began); took > stopWait+2*time.Second {
		t.Fatalf("stopping took %s, want about %s at most", took, stopWait)
	}
}

// waitListed waits for the broker to list a live session titled title. Registering answers before
// the sync loop reports to the broker, so a send straight after it can find no such session.
func (h *harness) waitListed(t *testing.T, title string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !h.listed(t, title) {
		if time.Now().After(deadline) {
			t.Fatalf("%s never reached the broker", title)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// listed reports whether the broker lists a live session titled title.
// waitListedAs waits for the broker to list session id, live, as title.
func (h *harness) waitListedAs(t *testing.T, id, title string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		sessions, err := h.store.Sessions(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(sessions, func(s wire.Session) bool { return s.ID == id && s.Title == title && s.Status != wire.StatusGone }) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s is never listed as %s", id, title)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (h *harness) listed(t *testing.T, title string) bool {
	t.Helper()
	sessions, err := h.store.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(sessions, func(s wire.Session) bool { return s.Title == title && s.Status != wire.StatusGone })
}

// waitState waits for the broker to record message id, sent by s1, in state want.
func (h *harness) waitState(t *testing.T, id string, want wire.State) wire.Message {
	t.Helper()
	return h.waitStateOf(t, "s1", id, want)
}

// waitStateOf waits for the broker to record message id, sent by from, in state want.
func (h *harness) waitStateOf(t *testing.T, from, id string, want wire.State) wire.Message {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		msgs, err := h.bus.Inbox(context.Background(), wire.Lookup{Session: from})
		if err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(msgs, func(m wire.Message) bool { return m.ID == id })
		if i < 0 {
			t.Fatalf("message %s isn't in %s's inbox", id, from)
		}
		m := msgs[i]
		if m.State == want {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("state = %s (%q), want %s", m.State, m.Reason, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestMessageBeingDeliveredIsntQueuedAgain(t *testing.T) {
	d := &daemon{
		seen:    map[string]time.Time{"busy": {}, "old": time.Now().Add(-2 * seenFor), "unreported": time.Now().Add(-2 * seenFor)},
		reports: map[string][]wire.StateUpdate{"unreported": {}},
		queues:  map[string][]wire.Message{}, running: map[string]bool{"r": true},
	}
	// The recipient's delivery is running, so enqueue only adds to its queue.
	d.enqueue(context.Background(), []wire.Message{{ID: "busy", To: "r"}, {ID: "unreported", To: "r"}, {ID: "old", To: "r"}})
	if q := d.queues["r"]; len(q) != 1 || q[0].ID != "old" {
		t.Fatalf("queue = %+v, want only the message whose result is long past", q)
	}
	if _, ok := d.seen["busy"]; !ok {
		t.Error("forgot a message still being delivered")
	}
}

// Two live sessions on a host can't share a title, which is how they are messaged.
func TestTitlesAreUniqueOnAHost(t *testing.T) {
	h := start(t)
	reg := func(id string, pid int) string {
		t.Helper()
		s, err := h.cl.Register(context.Background(), wire.Registration{ID: id, Title: "home", Harness: wire.HarnessOther, Handle: wire.Handle{PID: pid}})
		if err != nil {
			t.Fatal(err)
		}
		return s.Title
	}
	me := os.Getpid()
	if a, b, c := reg("a", me), reg("b", me), reg("c", me); a != "home" || b != "home-2" || c != "home-3" {
		t.Fatalf("titles = %q %q %q", a, b, c)
	}
	// Registering again, as a resumed session does, keeps the title it was given.
	if b := reg("b", me); b != "home-2" {
		t.Fatalf("b registered again as %q", b)
	}
	// A session that has ended doesn't hold its title.
	dead := exec.Command(os.Args[0], "-test.run=^$")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	if d := reg("d", dead.Process.Pid); d != "home-4" {
		t.Fatalf("d = %q", d)
	}
	if e := reg("e", me); e != "home-4" {
		t.Fatalf("e = %q, want the title a session that has ended held", e)
	}
}

// Registrations kept from before titles were unique are made unique when the daemon starts.
func TestKeptDuplicateTitlesAreMadeUnique(t *testing.T) {
	reg, err := loadRegistry(filepath.Join(t.TempDir(), "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := reg.put(session{Registration: wire.Registration{ID: id, Title: "home", Harness: wire.HarnessOther, Handle: wire.Handle{PID: os.Getpid()}}, Broker: id}, "home"); err != nil {
			t.Fatal(err)
		}
	}
	d := &daemon{log: slog.New(slog.NewTextHandler(io.Discard, nil)), reg: reg, discovered: map[string]session{}}
	d.retitle()
	titles := map[string]bool{}
	for _, r := range reg.all() {
		titles[r.Title] = true
	}
	if len(titles) != 3 || !titles["home"] {
		t.Fatalf("titles = %v, want three, one of them home", titles)
	}
}

// liveProcess is a process that runs until the returned func ends it: the fake Codex app-server,
// which lives while its input is open.
func liveProcess(t *testing.T) (pid int, end func()) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), fakeCodexEnv+"="+t.TempDir())
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	end = func() {
		in.Close()
		cmd.Wait()
	}
	t.Cleanup(end)
	return cmd.Process.Pid, end
}

// A session that registers while its predecessor still counts as live, as a restart or /clear
// does, gets a suffix, and its own title back once the predecessor has gone: a thread it was in
// still reaches it.
func TestASessionGetsItsOwnTitleBack(t *testing.T) {
	old := syncEvery
	syncEvery = 50 * time.Millisecond
	t.Cleanup(func() { syncEvery = old })
	h := start(t)
	pid, end := liveProcess(t)
	h.register(t, wire.Registration{ID: "b1", Title: "bob", Harness: wire.HarnessOther, Handle: wire.Handle{PID: pid}})
	s, err := h.cl.Register(context.Background(), wire.Registration{ID: "b2", Title: "bob", Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: h.claude.sock, ClaudeToken: "tok", PID: os.Getpid()}})
	if err != nil || s.Title != "bob-2" {
		t.Fatalf("the restarted session registered as %q, %v; want bob-2", s.Title, err)
	}
	h.waitListedAs(t, "b2", "bob-2")
	ask, err := h.send("m1", "bob-2", "which database?")
	if err != nil || ask.To != "b2" {
		t.Fatalf("send to bob-2 = %+v, %v", ask, err)
	}
	<-h.claude.got

	end()
	h.waitListedAs(t, "b2", "bob")
	m, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m2", From: wire.Identity{idVar: "s1"}, Thread: ask.Thread, Text: "still there?"})
	if err != nil || m.To != "b2" || m.ToTitle != "bob" || m.State != wire.StateDelivered {
		t.Fatalf("a reply on the thread = %+v, %v", m, err)
	}
	<-h.claude.got
	if m, err := h.send("m3", "bob", "hi"); err != nil || m.To != "b2" {
		t.Fatalf("send to bob = %+v, %v", m, err)
	}
}

// A kept registration is suffixed from its own title, not from the suffixed one it was given.
func TestRetitleStartsFromTheSessionsOwnTitle(t *testing.T) {
	reg, err := loadRegistry(filepath.Join(t.TempDir(), "registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	pid, end := liveProcess(t)
	d := &daemon{log: slog.New(slog.NewTextHandler(io.Discard, nil)), reg: reg, discovered: map[string]session{}}
	d.registering.Lock()
	for _, r := range []wire.Registration{
		{ID: "a", Title: "home", Harness: wire.HarnessOther, Handle: wire.Handle{PID: pid}},
		{ID: "b", Title: "home", Harness: wire.HarnessOther, Handle: wire.Handle{PID: os.Getpid()}},
	} {
		asked := r.Title
		r.Title = d.uniqueTitle(r)
		if err := reg.put(d.identify(r), asked); err != nil {
			t.Fatal(err)
		}
	}
	d.registering.Unlock()
	d.retitle()
	if b, _ := reg.get("b"); b.Title != "home-2" {
		t.Fatalf("b = %q while a holds home, want home-2", b.Title)
	}
	end()
	b, _ := reg.get("b")
	b.Title = "home"
	if got := d.uniqueTitle(b.Registration); got != "home" {
		t.Fatalf("b registering again once a has gone = %q, want home", got)
	}
	d.retitle()
	if b, _ := reg.get("b"); b.Title != "home" {
		t.Fatalf("b = %q once a has gone, want home", b.Title)
	}
}

func TestSendsToARole(t *testing.T) {
	h := start(t)
	h.register(t, wire.Registration{ID: "r1", Title: "recv", Group: "agentbus", Roles: []string{"ci-engineer"}, Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: h.claude.sock, ClaudeToken: "tok", PID: os.Getpid()}})
	deadline := time.Now().Add(5 * time.Second)
	for {
		sessions, err := h.cl.Sessions(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if i := slices.IndexFunc(sessions, func(s wire.Session) bool { return s.ID == "r1" }); i >= 0 &&
			slices.Equal(sessions[i].Roles, []string{"ci-engineer"}) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the role never reached the broker")
		}
		time.Sleep(10 * time.Millisecond)
	}
	m, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m1", From: wire.Identity{idVar: "s1"},
		Role: "ci-engineer", Group: "agentbus", Text: "hi"})
	if err != nil || m.To != "r1" || m.State != wire.StateDelivered {
		t.Fatalf("send to a role = %+v, %v", m, err)
	}
}

func TestRegistrationBoundsRoles(t *testing.T) {
	h := start(t)
	for name, roles := range map[string][]string{
		"empty role":     {""},
		"long role":      {strings.Repeat("r", wire.MaxName+1)},
		"too many roles": make([]string, wire.MaxRoles+1),
	} {
		_, err := h.cl.Register(context.Background(), wire.Registration{ID: "x", Title: "x", Roles: roles, Harness: wire.HarnessOther})
		var we *wire.Error
		if !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// /v1/config answers a caller of any protocol, so a CLI the daemon can't speak to can still learn
// which side is older; every other route still refuses it.
func TestConfigAnswersAnyProtocol(t *testing.T) {
	srv := httptest.NewServer((&daemon{cfg: Config{Host: "h1", IdentityVars: []string{idVar}}}).handler())
	t.Cleanup(srv.Close)
	get := func(path, proto string) *http.Response {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		req.Header.Set(wire.ProtocolHeader, proto)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
	for _, proto := range []string{"1.0", "99.7", ""} {
		resp := get("/v1/config", proto)
		var cfg wire.Config
		if err := json.NewDecoder(resp.Body).Decode(&cfg); err != nil || resp.StatusCode != http.StatusOK ||
			cfg.Protocol != wire.ProtocolVersion || cfg.Host != "h1" || cfg.Release != release.Version() {
			t.Errorf("config at protocol %q = %d %+v (%v)", proto, resp.StatusCode, cfg, err)
		}
		resp = get("/v1/sessions", proto)
		var we wire.Error
		if err := json.NewDecoder(resp.Body).Decode(&we); err != nil || we.Code != wire.ErrProtocol {
			t.Errorf("sessions at protocol %q = %d %+v (%v), want refused", proto, resp.StatusCode, we, err)
		}
	}
}

func TestStatsThroughTheDaemon(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	if m, err := h.send("m1", "recv", "hello"); err != nil || m.State != wire.StateDelivered {
		t.Fatalf("send = %+v, %v", m, err)
	}
	<-h.claude.got
	st, err := h.cl.Stats(ctx, time.Hour)
	if err != nil || st.Asks.Asked != 1 || st.Asks.Unanswered != 1 || st.Messages.Delivered != 1 {
		t.Fatalf("stats = %+v, %v", st, err)
	}
	var we *wire.Error
	if _, err := h.cl.Stats(ctx, -time.Hour); !errors.As(err, &we) || we.Code != wire.ErrBadRequest {
		t.Errorf("a negative period: %v, want bad_request", err)
	}
}

// A broker from before stats lacks the route, or, a protocol minor behind, refuses the daemon's: the
// CLI should hear which, not a bare 404 or a protocol number.
func TestStatsFromABrokerTooOld(t *testing.T) {
	older := "2.5"
	if maj, min, ok := strings.Cut(wire.ProtocolVersion, "."); ok {
		n, _ := strconv.Atoi(min)
		older = maj + "." + strconv.Itoa(n-1)
	}
	for name, broker := range map[string]http.HandlerFunc{
		"lacks the route": http.NotFound,
		"older protocol": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrProtocol,
				Message: "protocol " + wire.ProtocolVersion + " isn't supported; this end speaks " + older})
		},
	} {
		t.Run(name, func(t *testing.T) {
			bs := httptest.NewServer(broker)
			t.Cleanup(bs.Close)
			d := &daemon{cfg: Config{Broker: client.NewBroker(bs.Client(), bs.URL, "")}, reg: &registry{}}
			ds := httptest.NewServer(d.handler())
			t.Cleanup(ds.Close)
			_, err := client.New(ds.Client(), ds.URL).Stats(context.Background(), 0)
			var we *wire.Error
			if !errors.As(err, &we) || we.Code != wire.ErrUnsupported || !strings.Contains(we.Message, "broker is too old for stats") {
				t.Fatalf("stats from a broker that %s: %v, want unsupported, too old", name, err)
			}
		})
	}
}

// A session that ends while a message waits for it is reported to the broker before the message's
// failure, so a sender that hears of the failure finds the session ended. The message fails: it
// doesn't go to a session with the same seat.
func TestAnEndedSessionIsReportedBeforeItsMessageFails(t *testing.T) {
	h := start(t)
	h.register(t, wire.Registration{ID: "r1", Title: "recv", Group: "g", Roles: []string{"pm"}, Harness: wire.HarnessClaude,
		Handle: wire.Handle{ClaudeSocket: h.claude.sock, ClaudeToken: "tok", PID: os.Getpid()}})
	h.register(t, wire.Registration{ID: "r2", Title: "recv", Group: "g", Roles: []string{"pm"}, Harness: wire.HarnessOther})
	h.waitListed(t, "recv-2")
	h.claude.setStatus("busy")
	go h.send("m1", "recv", "hi")
	for !h.listedIn(t, "s1", "m1") {
		time.Sleep(20 * time.Millisecond)
	}
	h.claude.end()

	m := h.waitState(t, "m1", wire.StateFailed)
	if m.To != "r1" || m.Reason != "the session has ended" {
		t.Fatalf("m1 failed to %s (%q), want r1, which has ended", m.To, m.Reason)
	}
	_, err := h.cl.Send(context.Background(), wire.SendRequest{ID: "m2", From: wire.Identity{idVar: "s1"}, Thread: m.Thread, Text: "still there?"})
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrEnded || len(we.Candidates) != 1 || we.Candidates[0].ID != "r2" {
		t.Fatalf("a reply once m1 failed: %v, want session_ended naming r2", err)
	}
}

func (h *harness) listedIn(t *testing.T, session, id string) bool {
	t.Helper()
	msgs, err := h.bus.Inbox(context.Background(), wire.Lookup{Session: session})
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(msgs, func(m wire.Message) bool { return m.ID == id })
}
