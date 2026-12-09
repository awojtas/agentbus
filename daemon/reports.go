package daemon

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/awojtas/agentbus/local"
	"github.com/awojtas/agentbus/report"
	"github.com/awojtas/agentbus/wire"
)

// reportPoll is how often a Codex child's rollout is read for turns that have ended. Tests shorten
// it.
var reportPoll = 2 * time.Second

// rolloutMark is how far a child's rollout has been read for reports.
type rolloutMark struct {
	Rollout string `json:"rollout"`
	Offset  int64  `json:"offset"`
}

// codexReports reports each Codex child's ended turns to its parent: Codex has no hook here, so the
// daemon reads each turn's task_complete from the rollout. How far each rollout has been read is
// kept in reports.json, so a turn that ends while the daemon restarts is still reported, and a
// report's ID comes from where its line sits in the rollout, which Codex only appends to, so
// reading a turn twice doesn't report it twice.
type codexReports struct {
	d     *daemon
	path  string
	marks map[string]rolloutMark
	// held is, for each child held on a parent the broker doesn't know, the report it is held at,
	// so the wait is logged once.
	held map[string]int64
}

func newCodexReports(d *daemon, dir string) *codexReports {
	r := &codexReports{d: d, path: filepath.Join(dir, "reports.json"), marks: map[string]rolloutMark{}, held: map[string]int64{}}
	data, err := os.ReadFile(r.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		d.log.Warn("agentbus: reading report marks", "err", err)
	} else if err == nil && json.Unmarshal(data, &r.marks) != nil {
		// Losing the marks loses at most the turns that ended while the daemon was down.
		d.log.Warn("agentbus: report marks are corrupt; starting from each rollout's end")
		r.marks = map[string]rolloutMark{}
	}
	return r
}

func (r *codexReports) loop(ctx context.Context) {
	for sleep(ctx, reportPoll) {
		r.once(ctx)
	}
}

// once reads every Codex child's rollout once.
func (r *codexReports) once(ctx context.Context) {
	registered, discovered := r.d.sessions()
	live := map[string]bool{}
	changed := false
	for _, s := range append(registered, discovered...) {
		if s.Harness != wire.HarnessCodex || s.ParentID == "" || s.Handle.CodexRollout == "" {
			continue
		}
		live[s.ID] = true
		mark, ok := r.marks[s.ID]
		if !ok || mark.Rollout != s.Handle.CodexRollout {
			// A child seen for the first time, or on a new rollout, is read from the start: discovery
			// can find a child after its first turn has ended, and a turn already reported keeps its
			// ID, so the broker doesn't take it twice.
			mark = rolloutMark{Rollout: s.Handle.CodexRollout}
			r.marks[s.ID] = mark
			changed = true
		}
		if next := r.read(ctx, s, mark.Offset); next != mark.Offset {
			mark.Offset = next
			r.marks[s.ID] = mark
			changed = true
		}
	}
	for id := range r.marks {
		if !live[id] {
			delete(r.marks, id)
			delete(r.held, id)
			changed = true
		}
	}
	if changed {
		if data, err := json.Marshal(r.marks); err == nil {
			if err := local.WriteAtomic(r.path, data); err != nil {
				r.d.log.Warn("agentbus: saving report marks", "err", err)
			}
		}
	}
}

// read reports the turns that ended in s's rollout past offset, and returns how far it got: up to
// the last whole line, or to a report the broker couldn't be reached for, which is tried again next
// time.
func (r *codexReports) read(ctx context.Context, s wire.Registration, offset int64) int64 {
	f, err := os.Open(s.Handle.CodexRollout)
	if err != nil {
		return offset
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return offset
	}
	br := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := br.ReadBytes('\n')
		if err != nil {
			return offset
		}
		if last, ok := turnEnded(line); ok && !r.send(ctx, s, offset, last) {
			return offset
		}
		offset += int64(len(line))
	}
}

// turnEnded reads a rollout line for a turn's end and its last message.
func turnEnded(line []byte) (last string, ok bool) {
	var e struct {
		Type    string `json:"type"`
		Payload struct {
			Type string  `json:"type"`
			Last *string `json:"last_agent_message"`
		} `json:"payload"`
	}
	if json.Unmarshal(line, &e) != nil || e.Type != "event_msg" || e.Payload.Type != "task_complete" || e.Payload.Last == nil {
		return "", false
	}
	return *e.Payload.Last, true
}

// send reports one turn, and says whether to read on. It is false, and the turn is tried again,
// when the broker couldn't be reached or doesn't know the parent: a parent's registration reaches
// the broker on its host's next sync, which can come after its child's first turn. Any other
// refusal skips the turn.
func (r *codexReports) send(ctx context.Context, s wire.Registration, at int64, last string) bool {
	rep, ok := report.Of(last)
	if !ok {
		return true
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d", s.ID, s.Handle.CodexRollout, at))
	_, err := r.d.cfg.Broker.Queue(ctx, wire.Post{
		ID: "report-" + hex.EncodeToString(sum[:16]), From: s.ID,
		Kind: rep.Kind, Urgent: rep.Urgent, Text: rep.Text,
	})
	var we *wire.Error
	switch {
	case err == nil:
	case errors.As(err, &we) && we.Code == wire.ErrUnknownTo:
		if held, ok := r.held[s.ID]; !ok || held != at {
			r.held[s.ID] = at
			r.d.log.Warn("agentbus: holding a report until the broker knows its parent", "session", s.ID, "err", err)
		}
		return false
	case errors.As(err, &we):
		r.d.log.Warn("agentbus: the broker refused a report", "session", s.ID, "err", err)
	default:
		return false
	}
	delete(r.held, s.ID)
	return true
}
