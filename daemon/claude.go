package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	cc "github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/wire"
)

const (
	// claudeDial bounds connecting to a session's socket, which answers at once or not at all.
	claudeDial = 2 * time.Second
	// maxReceiptLine bounds one line on the receipt socket.
	maxReceiptLine = 64 << 10
)

// claudeReceiptWait is how long a delivery waits for a receipt. Claude Code sends none for a
// message it delivers at once, and a hold receipt within a second. Tests shorten it.
var claudeReceiptWait = 3 * time.Second

// claude delivers through Claude Code's cross-session messaging socket. The harness behaviour it
// relies on is in Spammy's docs/inter-agent-messaging.md#delivery.
type claude struct {
	// dir is Claude Code's configuration directory, which holds sessions/<pid>.json.
	dir string
	// receiptPath is the socket this process listens on for receipts. Claude Code writes a receipt
	// only to the process that sent the message, so the sender and this listener share a process.
	receiptPath string
	log         *slog.Logger
	// late gets a receipt its delivery didn't return, such as a held message's outcome. It can come
	// before the delivery has returned.
	late func(id string, st wire.State, reason string)

	mu      sync.Mutex
	waiting map[string]chan receipt
	// sent is each message written lately, by the UUID it was sent as.
	sent map[string]sentMessage
	// key is the file cc.Vouch keeps, or empty.
	key string
}

// sentMessage is a message a receipt may still come for: one held can wait days for a person.
type sentMessage struct {
	id string
	at time.Time
}

type receipt struct {
	Type   string `json:"type"`
	Action string `json:"action"`
	Status string `json:"status"`
	Reason string `json:"reason"`
	Orig   string `json:"orig_msg_id"`
}

// claudeDir is $CLAUDE_CONFIG_DIR, or .claude in the home directory.
func claudeDir() (string, error) {
	if d := os.Getenv("CLAUDE_CONFIG_DIR"); d != "" {
		return d, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".claude"), nil
}

// listen serves the receipt socket until the returned listener is closed.
func (c *claude) listen() (io.Closer, error) {
	ln, err := cc.Listen(c.receiptPath)
	if err != nil {
		return nil, fmt.Errorf("listen for Claude Code receipts: %w", err)
	}
	c.vouch()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go c.readReceipts(conn)
		}
	}()
	return ln, nil
}

// vouch lets Claude Code send receipts here. It is repeated before each delivery, since Claude Code
// may first run, or tidy its session records, after the daemon starts.
func (c *claude) vouch() {
	c.mu.Lock()
	defer c.mu.Unlock()
	key, err := cc.Vouch(c.dir, c.receiptPath)
	if err != nil {
		c.log.Warn("agentbus: Claude Code can't send receipts, so a message it holds shows as delivered", "err", err)
		return
	}
	c.key = key
}

// unvouch removes what vouch wrote, once the daemon takes no more receipts.
func (c *claude) unvouch() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.key != "" {
		os.Remove(c.key)
	}
}

func (c *claude) readReceipts(conn cc.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 4096), maxReceiptLine)
	for sc.Scan() {
		var r receipt
		if json.Unmarshal(sc.Bytes(), &r) != nil || r.Type != "control" || r.Action != "peer_message_status" || r.Orig == "" {
			continue
		}
		c.mu.Lock()
		m, known := c.sent[r.Orig]
		c.mu.Unlock()
		if !known {
			continue
		}
		r.Orig = m.id
		if c.take(r) {
			continue
		}
		st, reason := receiptState(r)
		c.late(r.Orig, st, reason)
	}
}

// take hands r to the delivery waiting for it, and reports whether one was. Sending under mu keeps
// a receipt from reaching a delivery that has stopped looking.
func (c *claude) take(r receipt) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case c.waiting[r.Orig] <- r:
		return true
	default:
		return false
	}
}

// receiptState maps a receipt's status. Only held and delivered were seen in phase 0; a denial's
// or expiry's exact status wasn't captured, so anything else is a failure with Claude Code's reason.
func receiptState(r receipt) (wire.State, string) {
	switch r.Status {
	case "held":
		return wire.StateHeld, r.Reason
	case "delivered":
		return wire.StateDelivered, r.Reason
	}
	reason := r.Reason
	if reason == "" {
		reason = "Claude Code answered " + r.Status
	}
	return wire.StateFailed, reason
}

// claudeRecord is the part of sessions/<pid>.json the adapter reads.
type claudeRecord struct {
	Status string `json:"status"`
	Socket string `json:"messagingSocketPath"`
}

// status reads the session's state from Claude Code's own record of it. A record for another
// socket means the pid now belongs to a different session.
func (c *claude) status(h wire.Handle) wire.SessionStatus {
	st, _ := c.state(h)
	return st
}

// state is status, and whether a busy session is stopped on a person's answer.
func (c *claude) state(h wire.Handle) (st wire.SessionStatus, waiting bool) {
	if !alive(h.PID) {
		return wire.StatusGone, false
	}
	data, err := os.ReadFile(filepath.Join(c.dir, "sessions", strconv.Itoa(h.PID)+".json"))
	if err != nil {
		// Claude Code writes the record soon after it starts; until then the session isn't ready.
		return wire.StatusBusy, false
	}
	var rec claudeRecord
	if json.Unmarshal(data, &rec) != nil {
		return wire.StatusBusy, false
	}
	if rec.Socket != "" && rec.Socket != h.ClaudeSocket {
		return wire.StatusGone, false
	}
	switch rec.Status {
	// shell is at the prompt with background shells running, and takes a message as a turn at once.
	case "idle", "shell":
		return wire.StatusIdle, false
	// A permission or input prompt.
	case "waiting":
		return wire.StatusBusy, true
	}
	// Any status Claude Code adds later stays busy.
	return wire.StatusBusy, false
}

// deliver writes m to the session's socket and waits briefly for a receipt. It returns StateQueued
// only when ctx ends before anything was written. A message fully written by then has until settle,
// which outlives ctx, ends: no receipt is the usual sign of a delivery, so giving up sooner would call
// a delivered message unconfirmed.
func (c *claude) deliver(ctx, settle context.Context, h wire.Handle, m wire.Message) (wire.State, string) {
	if h.ClaudeSocket == "" {
		return wire.StateFailed, "the session registered no Claude Code socket"
	}
	ch := make(chan receipt, 1)
	c.mu.Lock()
	c.waiting[m.ID] = ch
	maps.DeleteFunc(c.sent, func(_ string, s sentMessage) bool { return time.Since(s.at) > followFor })
	c.sent[messageUUID(m.ID)] = sentMessage{m.ID, time.Now()}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiting, m.ID)
		c.mu.Unlock()
		// One taken since this last looked would otherwise be lost.
		select {
		case r := <-ch:
			st, reason := receiptState(r)
			c.late(m.ID, st, reason)
		default:
		}
	}()

	const stopped = "the daemon stopped before Claude Code answered"
	refused, wrote, err := c.write(ctx, settle, h, m)
	if err != nil {
		switch {
		case ctx.Err() == nil:
			return wire.StateFailed, err.Error()
		case wrote:
			return wire.StateUnconfirmed, stopped
		}
		return wire.StateQueued, ""
	}
	t := time.NewTimer(claudeReceiptWait)
	defer t.Stop()
	const refusal = "Claude Code refused the message: the session has ended, or doesn't accept the token agentbus has for it"
	select {
	case r := <-ch:
		return receiptState(r)
	case <-refused:
		return wire.StateFailed, refusal
	case <-t.C:
		return wire.StateDelivered, ""
	case <-settle.Done():
		select {
		case r := <-ch:
			return receiptState(r)
		case <-refused:
			return wire.StateFailed, refusal
		default:
			return wire.StateUnconfirmed, stopped
		}
	}
}

// write sends m to the session, unless ctx ends first, and waits for it to be read, or for settle to
// end. With an error it reports whether any of m was written. On a named pipe it returns at once
// instead, since Claude Code leaves the pipe open after reading a message; it closes it on a token it
// doesn't accept, and refused is then closed.
func (c *claude) write(ctx, settle context.Context, h wire.Handle, m wire.Message) (refused <-chan struct{}, wrote bool, err error) {
	c.vouch()
	token := h.ClaudeToken
	if cc.IsPipe(h.ClaudeSocket) {
		// Never the session's own token instead, which would skip its person's approval.
		if token, err = cc.PeerToken(c.dir, h.ClaudeSocket, h.PID); err != nil {
			return nil, false, fmt.Errorf("can't read the session's key: %w", err)
		}
	}
	dctx, cancel := context.WithTimeout(ctx, claudeDial)
	defer cancel()
	conn, err := cc.Dial(dctx, h.ClaudeSocket)
	if err != nil {
		return nil, false, fmt.Errorf("can't reach the session's socket: %w", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	conn.SetDeadline(deadline)
	// mu keeps a stop that comes as the write ends from cutting short the wait after it.
	var mu sync.Mutex
	written := false
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		if !written {
			conn.SetDeadline(time.Now())
		}
	})
	defer stop()
	from := "uds:" + c.receiptPath
	auth, _ := json.Marshal(map[string]string{"type": "auth", "token": token})
	// No from-mode: Claude Code doesn't verify it, so agentbus claims no permission mode.
	content := fmt.Sprintf("<cross-session-message from=%s from-name=%s>\n%s\n</cross-session-message>",
		attr(from), attr(sender(m)), escapeBody(frame(m, sentAt(m.Sent, time.Now()))))
	user, _ := json.Marshal(map[string]any{
		"msgV":     1,
		"msg_id":   messageUUID(m.ID), // a receipt names the message only when its ID is a UUID
		"type":     "user",
		"message":  map[string]string{"role": "user", "content": content},
		"priority": "next",
		"from":     from,
	})
	if n, err := conn.Write(append(append(append(auth, '\n'), user...), '\n')); err != nil {
		conn.Close()
		return nil, n > 0, fmt.Errorf("write to the session's socket: %w", err)
	}
	mu.Lock()
	written = true
	conn.SetDeadline(deadline)
	mu.Unlock()
	if cc.IsPipe(h.ClaudeSocket) {
		closed := make(chan struct{})
		conn.SetDeadline(time.Now().Add(claudeReceiptWait))
		go func() {
			defer conn.Close()
			if _, err := io.Copy(io.Discard, conn); !errors.Is(err, os.ErrDeadlineExceeded) {
				close(closed)
			}
		}()
		return closed, true, nil
	}
	defer conn.Close()
	defer context.AfterFunc(settle, func() { conn.SetDeadline(time.Now()) })()
	if uc, ok := conn.(interface{ CloseWrite() error }); ok {
		uc.CloseWrite()
	}
	// Claude Code closes the connection once it has read the message.
	if _, err := io.Copy(io.Discard, io.LimitReader(conn, maxReceiptLine)); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		c.log.Debug("agentbus: reading Claude Code's close", "err", err)
	}
	return nil, true, nil
}

// frame is how a message reads in the recipient: marked as from another agent, or from a person,
// with how to reply. A reply on a thread goes to its other agent, never to the person, who reads the
// thread instead. sent is when it was sent, as sentAt or sentOver gives it.
func frame(m wire.Message, sent string) string {
	if m.Kind == kindNotice {
		return m.Text
	}
	if m.Person {
		return fmt.Sprintf("[message from a person, who reads this thread · thread %s · agentbus reply %s \"…\" "+
			"goes to the other agent in it · %s]\n%s", m.Thread, m.Thread, sent, m.Text)
	}
	return fmt.Sprintf("[agent message from %s/%s · thread %s · reply: agentbus reply %s \"…\" · %s]\n%s",
		m.FromHost, m.FromTitle, m.Thread, m.Thread, sent, m.Text)
}

// sentAt is when a message was sent, in the host's time zone, and how long before read when that is
// a minute or more. The broker's clock sets sent, so it can be ahead of read; that gives no age.
func sentAt(sent, read time.Time) string {
	return sentAgo(sent, read, "")
}

// sentOver is sentAt for a message read at some unknown time after now: its age is a lower bound.
func sentOver(sent, now time.Time) string {
	return sentAgo(sent, now, "over ")
}

func sentAgo(sent, at time.Time, bound string) string {
	s := "sent " + sent.Local().Format("2006-01-02 15:04:05 -07:00")
	age := at.Sub(sent).Truncate(time.Minute)
	if age < time.Minute {
		return s
	}
	ago := strings.TrimSuffix(age.String(), "0s")
	if strings.HasSuffix(ago, "h0m") {
		ago = strings.TrimSuffix(ago, "0m")
	}
	return s + " (" + bound + ago + " ago)"
}

// sender is who a message is from, as its recipient is told.
func sender(m wire.Message) string {
	if m.Kind == kindNotice {
		return "agentbus"
	}
	if m.Person {
		return "a person"
	}
	return m.FromHost + "/" + m.FromTitle
}

func attr(s string) string {
	return `"` + strings.NewReplacer(`&`, "&amp;", `"`, "&quot;", `<`, "&lt;", `>`, "&gt;", "\n", " ").Replace(s) + `"`
}

// escapeBody stops a message's text from closing its element early.
func escapeBody(s string) string {
	return strings.ReplaceAll(s, "</cross-session-message", "&lt;/cross-session-message")
}
