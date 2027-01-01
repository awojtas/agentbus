package daemon

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

const (
	// codexRPCWait bounds one exchange with a Codex app-server. Its first start on a host has taken
	// over 12 seconds, fetching its plugin marketplaces.
	codexRPCWait = 45 * time.Second
	// codexTail is how much of a rollout's end is read for the session's state.
	codexTail = 256 << 10
	// maxRPCLine bounds one line from the app-server; a queue listing echoes every queued message.
	maxRPCLine = 8 << 20
)

// codexBin is the Codex CLI, and codexPoll how often a delivery looks for its message in the
// rollout. Tests replace both.
var (
	codexBin  = "codex"
	codexPoll = time.Second
	// codexSettle is how long the rollout is watched for a turn started with a message that has left
	// the queue: Codex starts the turn first, and records it a moment later.
	codexSettle = 10 * time.Second
	// codexOpenWait bounds that for a turn that has started and not recorded its message. Hooks and a
	// compaction can hold it up for minutes, but a Codex that dies there never records it.
	codexOpenWait = 10 * time.Minute
)

// codexRetry is the wait after a request Codex's app-server didn't answer: each starts one. Looking
// again for a message Codex may have doubles it each time, up to codexRetryMax. Tests shorten it.
var codexRetry = 15 * time.Second

const codexRetryMax = 5 * time.Minute

// codexAppServer is how the daemon starts its app-server: its own process, embedded, so it needs
// no shared daemon, with hooks and notify off since it only edits a thread's queue. A thread a
// shared daemon runs still picks the message up: the queue is kept on disk.
var codexAppServer = []string{"app-server", "--disable", "hooks", "-c", "notify=[]"}

// codex delivers through a Codex thread's queue (thread/queue/add), which Codex drains once the
// thread's current turn ends, never during one. The harness behaviour it relies on is in Spammy's
// docs/inter-agent-messaging.md#delivery.
type codex struct {
	log *slog.Logger
	// poll is how often a delivery looks for its message in the rollout.
	poll time.Duration
}

// messageUUID is the ID a message is given to a harness with, as the harnesses name one back only by
// a UUID. For Codex it is the clientUserMessageId, which Codex records on the user message it starts
// the turn with, and which is how delivery is confirmed. Derived from the message's ID, so a
// redelivery after a restart finds the first one rather than queueing twice.
func messageUUID(msgID string) string {
	h := sha256.Sum256([]byte("agentbus:" + msgID))
	h[6] = h[6]&0x0f | 0x80 // version 8: custom
	h[8] = h[8]&0x3f | 0x80 // RFC 9562 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[0:4], h[4:6], h[6:8], h[8:10], h[10:16])
}

// status reads whether the thread is mid-turn from the end of its rollout. A session that has
// registered no rollout, or whose rollout doesn't exist yet, hasn't started a turn.
func (c *codex) status(h wire.Handle) wire.SessionStatus {
	if h.PID != 0 && !alive(h.PID) {
		return wire.StatusGone
	}
	if h.CodexRollout == "" {
		return wire.StatusIdle
	}
	f, err := os.Open(h.CodexRollout)
	if err != nil {
		return wire.StatusIdle
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return wire.StatusIdle
	}
	from := max(info.Size()-codexTail, 0)
	buf := make([]byte, info.Size()-from)
	if _, err := f.ReadAt(buf, from); err != nil && !errors.Is(err, io.EOF) {
		return wire.StatusIdle
	}
	busy, seen := codexTurn(buf)
	if !seen && from > 0 {
		// A turn long enough to fill the tail is still running.
		return wire.StatusBusy
	}
	if busy {
		return wire.StatusBusy
	}
	return wire.StatusIdle
}

// codexTurn reports whether the rollout lines in b end inside a turn, and whether they hold any
// turn event at all.
func codexTurn(b []byte) (busy, seen bool) {
	for _, line := range bytes.Split(b, []byte("\n")) {
		if !bytes.Contains(line, []byte(`"event_msg"`)) {
			continue
		}
		var e struct {
			Type    string `json:"type"`
			Payload struct {
				Type string `json:"type"`
			} `json:"payload"`
		}
		if json.Unmarshal(line, &e) != nil || e.Type != "event_msg" {
			continue
		}
		switch e.Payload.Type {
		case "task_started":
			busy, seen = true, true
		case "task_complete", "turn_aborted":
			busy, seen = false, true
		}
	}
	return busy, seen
}

// deliver queues m on the session's thread and waits until the rollout shows a turn started with
// it. current gives the session's handle as registered now, and false once the session has gone;
// its message is then taken back off the queue, so it can't surface when the thread is next
// resumed, unless a turn already has it. It returns StateQueued only when ctx ends first, leaving the
// message for the next daemon to find at Codex, or to queue if hand wasn't called. handed is whether an
// earlier daemon is known to have queued the message, which then isn't queued again, and hand records
// that this one does. A message Codex may have, though it never answered, is waited for like a queued one
// while the daemon looks for it again. asked closes when the sender takes the message back, which works
// until a turn has taken it off the queue.
func (c *codex) deliver(ctx context.Context, h wire.Handle, m wire.Message, handed bool, hand func(), asked <-chan struct{}, current func() (wire.Handle, bool)) (wire.State, string) {
	if h.CodexThread == "" {
		return wire.StateFailed, "the session registered no Codex thread"
	}
	id := messageUUID(m.ID)
	w := &rolloutWatch{want: []byte(id)}
	if w.landed(h.CodexRollout) {
		return wire.StateDelivered, ""
	}
	// Codex keeps the text as it is queued, and when the turn ahead of it ends isn't known, so its age
	// is a bound, raised while it waits.
	written := time.Now()
	item, given, err := c.enqueue(ctx, h.CodexThread, id, frame(m, sentOver(m.Sent, written)), handed, hand)
	if err != nil && ctx.Err() != nil {
		return wire.StateQueued, ""
	}
	if err != nil && !given {
		return wire.StateFailed, err.Error()
	}
	// doubt is why it isn't known to have arrived, should it turn out to be nowhere.
	doubt := handedReason
	if err != nil && !handed {
		doubt = err.Error() + ", so whether it arrived isn't known"
	}
	gone := func() (wire.State, string) {
		// A turn may be starting with it, which the rollout shows only once hooks or a compaction have run.
		st, reason, err := c.settleHanded(ctx, w, h.CodexRollout, doubt)
		if err != nil {
			return wire.StateQueued, ""
		}
		return st, reason
	}
	if err == nil && item == "" {
		return gone()
	}
	// look is when to look on the queue again for a message with no item yet, and wait the time between.
	wait := codexRetry
	look := time.Now().Add(wait)
	if err != nil {
		c.log.Warn("agentbus: Codex may have a message it didn't answer for; looking for it again", "id", m.ID, "thread", h.CodexThread, "err", err)
	}
	next := nextRewrite(m.Sent, written)
	// recall is when to try to take the message back; zero is never.
	var recall time.Time
	// unanswered is whether Codex may have taken the message back already without saying so.
	unanswered := false
	for {
		t := time.NewTimer(c.poll)
		select {
		case <-t.C:
		case <-asked:
			t.Stop()
			asked, recall, look, wait = nil, time.Now(), time.Now(), codexRetry
		case <-ctx.Done():
			t.Stop()
			return wire.StateQueued, ""
		}
		now, ok := current()
		// The message is on the queue of the thread it was given to, whichever the session has now.
		ok = ok && now.CodexThread == h.CodexThread
		if ok {
			h = now
		}
		if w.landed(h.CodexRollout) {
			return wire.StateDelivered, ""
		}
		// left is why the message may still be on an ended session's queue.
		var left error
		if item == "" && (!ok || !time.Now().Before(look)) {
			written := time.Now()
			item, _, left = c.enqueue(ctx, h.CodexThread, id, frame(m, sentOver(m.Sent, written)), true, hand)
			switch {
			case left != nil:
				c.log.Debug("agentbus: looking for a message Codex may have", "id", m.ID, "thread", h.CodexThread, "err", left)
				wait = min(wait*2, codexRetryMax)
				look = time.Now().Add(wait)
			case item == "":
				return gone()
			default:
				next = nextRewrite(m.Sent, written)
			}
		}
		if item != "" && !recall.IsZero() && !time.Now().Before(recall) {
			recall = time.Time{}
			deleted, sent, err := c.withdraw(ctx, h.CodexThread, item)
			switch {
			case err != nil:
				unanswered = unanswered || sent
				c.log.Warn("agentbus: withdrawing a message from a Codex thread's queue", "thread", h.CodexThread, "err", err)
				recall = time.Now().Add(codexRetry)
			case deleted || unanswered:
				st, reason, err := c.settle(ctx, w, h.CodexRollout)
				if err != nil {
					return wire.StateQueued, ""
				}
				return st, reason
			}
			// Otherwise a turn has taken it, and the rollout will show it.
		}
		if ok {
			if written := time.Now(); item != "" && m.Kind != kindNotice && !written.Before(next) {
				// Refused once the turn has taken the message, and otherwise its older bound still holds.
				if err := c.rewrite(ctx, h.CodexThread, item, frame(m, sentOver(m.Sent, written))); err != nil {
					c.log.Debug("agentbus: rewriting the age of a message in a Codex thread's queue", "thread", h.CodexThread, "err", err)
				}
				next = nextRewrite(m.Sent, written)
			}
			continue
		}
		if item != "" {
			_, _, left = c.withdraw(ctx, h.CodexThread, item)
		}
		if left != nil {
			c.log.Warn("agentbus: taking a message back off an ended Codex thread's queue", "thread", h.CodexThread, "err", left)
		}
		st, reason, err := c.settle(ctx, w, h.CodexRollout)
		switch {
		case err != nil:
			// Off the queue, it can't be left there for the next daemon.
			return wire.StateUnconfirmed, "the agentbus daemon stopped as the session ended, so whether a turn had it isn't known"
		case st == wire.StateWithdrawn && left != nil:
			return wire.StateUnconfirmed, "the session has ended, and the message may still be on its Codex queue, to arrive if it is resumed: " + left.Error()
		case st == wire.StateWithdrawn && unanswered:
			return wire.StateWithdrawn, ""
		case st == wire.StateWithdrawn:
			return wire.StateFailed, endedReason
		}
		return st, reason
	}
}

// nextRewrite is when a queued message whose text was written at written is due new text: each time its
// age has doubled, from a minute, but at least hourly. Each rewrite starts an app-server.
func nextRewrite(sent, written time.Time) time.Time {
	age := max(written.Sub(sent).Truncate(time.Minute), 0)
	return sent.Add(age + min(max(age, time.Minute), time.Hour))
}

// rolloutWatch looks for a user message in a rollout, reading only what was added since its last
// look: a turn can run for an hour, and a rollout can be many megabytes.
type rolloutWatch struct {
	want   []byte
	path   string
	offset int64
	// open is whether the rollout ends in a turn that hasn't recorded its message yet, as while hooks
	// or a compaction run ahead of it.
	open bool
}

// landed reports whether the rollout records a user message carrying w.want. Without a rollout the
// thread has started no turn, so nothing has landed.
func (w *rolloutWatch) landed(path string) bool {
	if path == "" {
		return false
	}
	if path != w.path {
		w.path, w.offset, w.open = path, 0, false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	if _, err := f.Seek(w.offset, io.SeekStart); err != nil {
		return false
	}
	r := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			// A line still being written is read again, whole, next time.
			return false
		}
		w.offset += int64(len(line))
		// Quotes inside a line's own strings are escaped, so these match only its structure.
		switch {
		case bytes.Contains(line, []byte(`"UserMessage"`)):
			w.open = false
			if bytes.Contains(line, w.want) {
				return true
			}
		case bytes.Contains(line, []byte(`"task_started"`)):
			w.open = true
		case bytes.Contains(line, []byte(`"task_complete"`)), bytes.Contains(line, []byte(`"turn_aborted"`)):
			w.open = false
		}
	}
}

type queuedSubmission struct {
	ID       string `json:"id"`
	ClientID string `json:"clientUserMessageId"`
}

// enqueue queues text on thread as clientID and returns the queue item's ID. One an earlier daemon
// queued gets the new text instead, or, if it is handed and no longer on the queue, is left alone, and
// the ID is empty. hand is called just before Codex is given the message. With an error, given is
// whether Codex may have the message all the same.
func (c *codex) enqueue(ctx context.Context, thread, clientID, text string, handed bool, hand func()) (item string, given bool, err error) {
	given = handed
	err = c.rpc(ctx, func(call rpcCall) error {
		queued, err := listQueue(call, thread)
		if err != nil {
			return err
		}
		for _, q := range queued {
			if q.ClientID == clientID {
				item = q.ID
				hand()
				if err := update(call, thread, item, text); err != nil {
					c.log.Debug("agentbus: rewriting a message an earlier daemon queued at Codex", "thread", thread, "err", err)
				}
				return nil
			}
		}
		if handed {
			return nil
		}
		hand()
		var added struct {
			Queued queuedSubmission `json:"queuedSubmission"`
		}
		err = call("thread/queue/add", map[string]any{
			"threadId":            thread,
			"clientUserMessageId": clientID,
			"input":               textInput(text),
		}, &added)
		item = added.Queued.ID
		given = err == nil || errors.Is(err, errUnanswered)
		return err
	})
	return item, given, err
}

// rewrite gives a queued item new text. Codex keeps its client ID and its place in the queue, and
// refuses once a turn has taken the item, so it can neither lose nor repeat the message.
func (c *codex) rewrite(ctx context.Context, thread, item, text string) error {
	return c.rpc(ctx, func(call rpcCall) error { return update(call, thread, item, text) })
}

func update(call rpcCall, thread, item, text string) error {
	return call("thread/queue/update", map[string]any{
		"threadId":           thread,
		"queuedSubmissionId": item,
		"input":              textInput(text),
	}, nil)
}

func textInput(text string) []map[string]any {
	return []map[string]any{{"type": "text", "text": text}}
}

// settle says what became of the message w looks for, once it has left the queue. Codex
// reads an item, starts its turn and only then deletes it, so a delete from here can find an item a
// turn already has. The rollout tells: such a turn shows there as started, then with its message.
func (c *codex) settle(ctx context.Context, w *rolloutWatch, rollout string) (wire.State, string, error) {
	if rollout == "" {
		return wire.StateUnconfirmed, "the session registered no Codex rollout, so whether a turn had it isn't known", nil
	}
	for began := time.Now(); ; {
		if w.landed(rollout) {
			return wire.StateDelivered, "", nil
		}
		waited := time.Since(began)
		if waited > codexSettle && !w.open {
			return wire.StateWithdrawn, "", nil
		}
		if waited > codexOpenWait {
			return wire.StateUnconfirmed, "a Codex turn started and never recorded its message, so whether it had this one isn't known", nil
		}
		if !sleep(ctx, c.poll) {
			return "", "", ctx.Err()
		}
	}
}

// withdraw takes an item off a thread's queue, and reports whether it was still there. That alone
// doesn't say no turn has it: see settle. With an error, unanswered is whether Codex may have done it
// all the same.
func (c *codex) withdraw(ctx context.Context, thread, item string) (deleted, unanswered bool, err error) {
	err = c.rpc(ctx, func(call rpcCall) error {
		deleted, err = remove(call, thread, item)
		unanswered = errors.Is(err, errUnanswered)
		return err
	})
	return deleted, unanswered, err
}

func remove(call rpcCall, thread, item string) (bool, error) {
	var out struct {
		Deleted bool `json:"deleted"`
	}
	err := call("thread/queue/delete", map[string]any{"threadId": thread, "queuedSubmissionId": item}, &out)
	return out.Deleted, err
}

// recall takes back message msgID, which an earlier daemon may have queued on the session's thread,
// and says what became of it. handed is whether one is known to have. unanswered, kept from one try to
// the next, is the thread Codex may have taken it off without saying so.
func (c *codex) recall(ctx context.Context, h wire.Handle, msgID string, handed bool, unanswered *string) (wire.State, string, error) {
	id := messageUUID(msgID)
	w := &rolloutWatch{want: []byte(id)}
	deleted := false
	err := c.rpc(ctx, func(call rpcCall) error {
		q, err := listQueue(call, h.CodexThread)
		if err != nil {
			return err
		}
		for _, item := range q {
			if item.ClientID == id {
				handed = true
				deleted, err = remove(call, h.CodexThread, item.ID)
				if errors.Is(err, errUnanswered) {
					*unanswered = h.CodexThread
				}
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", "", err
	}
	if !handed && *unanswered == "" {
		return wire.StateWithdrawn, "", nil
	}
	if deleted || *unanswered == h.CodexThread {
		return c.settle(ctx, w, h.CodexRollout)
	}
	return c.settleHanded(ctx, w, h.CodexRollout, handedReason)
}

// settleHanded is settle for a message handed over without an answer, as by an earlier daemon, and not
// found on the queue. One no turn shows isn't certainly withdrawn: Codex may never have queued it.
// doubt is the reason given then.
func (c *codex) settleHanded(ctx context.Context, w *rolloutWatch, rollout, doubt string) (wire.State, string, error) {
	st, reason, err := c.settle(ctx, w, rollout)
	if st == wire.StateWithdrawn {
		return wire.StateUnconfirmed, doubt, nil
	}
	return st, reason, err
}

func listQueue(call rpcCall, thread string) ([]queuedSubmission, error) {
	var listed struct {
		Data []queuedSubmission `json:"data"`
	}
	err := call("thread/queue/list", map[string]any{"threadId": thread}, &listed)
	return listed.Data, err
}

// errUnanswered marks a request the app-server was sent and gave no answer to, so it may have done it.
var errUnanswered = errors.New("unanswered")

// unanswered is an errUnanswered that reads as its own error alone.
type unanswered struct{ error }

func (unanswered) Is(target error) bool { return target == errUnanswered }

// rpcCall makes one JSON-RPC request and decodes its result into out, when out isn't nil.
type rpcCall func(method string, params, out any) error

// rpc starts an app-server, initializes it, runs f against it and stops it.
func (c *codex) rpc(ctx context.Context, f func(rpcCall) error) error {
	bin, err := exec.LookPath(codexBin)
	if err != nil {
		return errors.New("Codex isn't installed on this host")
	}
	ctx, cancel := context.WithTimeout(ctx, codexRPCWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, codexAppServer...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr := &limitedWriter{n: 4 << 10}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start Codex's app-server: %w", err)
	}
	defer func() {
		stdin.Close()
		cancel()
		cmd.Wait()
	}()

	enc := json.NewEncoder(stdin)
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64<<10), maxRPCLine)
	next := 0
	call := func(method string, params, out any) error {
		next++
		if err := enc.Encode(map[string]any{"id": next, "method": method, "params": params}); err != nil {
			return fmt.Errorf("%s: %w", method, err)
		}
		for sc.Scan() {
			var resp struct {
				ID     *int            `json:"id"`
				Method string          `json:"method"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if json.Unmarshal(sc.Bytes(), &resp) != nil || resp.ID == nil || resp.Method != "" || *resp.ID != next {
				// A notification, or a request from the server this client doesn't take.
				continue
			}
			if resp.Error != nil {
				return fmt.Errorf("Codex refused %s: %s", method, resp.Error.Message)
			}
			if out == nil {
				return nil
			}
			if err := json.Unmarshal(resp.Result, out); err != nil {
				return unanswered{fmt.Errorf("Codex's answer to %s can't be read: %w", method, err)}
			}
			return nil
		}
		if ctx.Err() != nil {
			return unanswered{fmt.Errorf("Codex's app-server didn't answer %s in time", method)}
		}
		detail := strings.TrimSpace(stderr.String())
		if i := strings.LastIndex(detail, "\n"); i >= 0 {
			detail = detail[i+1:]
		}
		return unanswered{fmt.Errorf("Codex's app-server stopped before answering %s: %s", method, detail)}
	}
	if err := call("initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "agentbus", "version": wire.ProtocolVersion},
		"capabilities": map[string]any{"experimentalApi": true},
	}, nil); err != nil {
		return err
	}
	if err := enc.Encode(map[string]string{"method": "initialized"}); err != nil {
		return err
	}
	return f(call)
}

// limitedWriter keeps the first n bytes written to it and drops the rest. The process writes it
// while a call reads it.
type limitedWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
	n   int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if k := min(len(p), l.n); k > 0 {
		l.buf.Write(p[:k])
		l.n -= k
	}
	return len(p), nil
}

func (l *limitedWriter) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}
