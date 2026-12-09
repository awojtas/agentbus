// Package wire holds the types the CLI, the daemon and the broker exchange. The contracts that use
// them are in docs/api.md.
package wire

import (
	"strconv"
	"strings"
	"time"
)

// ProtocolVersion is sent as the Agentbus-Protocol header on every request. A server accepts its own
// major version at its own minor or the one before, so the package and its hosts can update apart.
const ProtocolVersion = "1.0"

// ProtocolHeader carries ProtocolVersion.
const ProtocolHeader = "Agentbus-Protocol"

// MaxText bounds a message's text in bytes.
const MaxText = 16 << 10

// SendWait is how long a send waits for its delivery result before reporting the message as queued.
const SendWait = 30 * time.Second

type Harness string

const (
	HarnessClaude   Harness = "claude"
	HarnessCodex    Harness = "codex"
	HarnessOpenCode Harness = "opencode"
	HarnessOther    Harness = "other"
)

type SessionStatus string

const (
	StatusIdle SessionStatus = "idle"
	StatusBusy SessionStatus = "busy"
	// StatusGone is a session whose process has exited; it stays listed so its threads still resolve.
	StatusGone SessionStatus = "gone"
)

// Session is a registered session as the broker lists it.
type Session struct {
	ID       string        `json:"id"`
	Host     string        `json:"host"`
	Title    string        `json:"title"`
	Group    string        `json:"group,omitempty"`
	Harness  Harness       `json:"harness"`
	ParentID string        `json:"parentId,omitempty"`
	Status   SessionStatus `json:"status"`
	LastSeen time.Time     `json:"lastSeen"`
}

// Registration is what a session's hook or plugin sends its host's daemon. Registering again with
// the same ID replaces the earlier registration, handle included.
type Registration struct {
	ID       string  `json:"id"`
	Title    string  `json:"title"`
	Group    string  `json:"group,omitempty"`
	Harness  Harness `json:"harness"`
	ParentID string  `json:"parentId,omitempty"`
	Handle   Handle  `json:"handle"`
}

// Handle is how the daemon reaches a session. It stays on the session's host: the broker never
// stores it.
type Handle struct {
	ClaudeSocket string `json:"claudeSocket,omitempty"`
	ClaudeToken  string `json:"claudeToken,omitempty"`
	PID          int    `json:"pid,omitempty"`
	CodexThread  string `json:"codexThread,omitempty"`
	// CodexRollout is the thread's rollout file, where its turns and delivered messages show.
	CodexRollout    string `json:"codexRollout,omitempty"`
	OpenCodeSession string `json:"openCodeSession,omitempty"`
	Pane            string `json:"pane,omitempty"`
}

type Kind string

const (
	KindMessage Kind = "message"
	// KindCompletion is a child's done line, routed to its parent.
	KindCompletion Kind = "completion"
	// KindProgress is a child's turn that ended with neither a done line nor a question; the parent
	// reads it without being woken.
	KindProgress Kind = "progress"
)

type State string

const (
	StateQueued    State = "queued"
	StateDelivered State = "delivered"
	// StateHeld is waiting on the recipient's owner to approve it (Claude Code's hold).
	StateHeld        State = "held"
	StateFailed      State = "failed"
	StateUnconfirmed State = "unconfirmed"
	// StateRecorded is a report kept for its recipient to read, never delivered: a child's progress
	// that isn't urgent.
	StateRecorded State = "recorded"
)

// Message is one message in a thread, with its delivery state.
type Message struct {
	ID        string    `json:"id"`
	Thread    string    `json:"thread"`
	From      string    `json:"from"`
	FromHost  string    `json:"fromHost"`
	FromTitle string    `json:"fromTitle"`
	To        string    `json:"to"`
	ToHost    string    `json:"toHost"`
	ToTitle   string    `json:"toTitle"`
	Kind      Kind      `json:"kind"`
	Urgent    bool      `json:"urgent,omitempty"`
	Text      string    `json:"text"`
	State     State     `json:"state"`
	Reason    string    `json:"reason,omitempty"`
	Sent      time.Time `json:"sent"`
	Updated   time.Time `json:"updated"`
}

// Identity is the environment a CLI found itself in: the values of the variables the daemon's
// config names (Config.IdentityVars). The daemon resolves it to a session ID.
type Identity map[string]string

// Config is what the daemon tells a client about itself.
type Config struct {
	Protocol     string   `json:"protocol"`
	Host         string   `json:"host"`
	IdentityVars []string `json:"identityVars"`
}

// SendRequest asks the daemon to send a message. To is a title or host/title for a new thread;
// Thread instead replies on an existing one, to its other participant. A completion or progress
// report with neither goes to the sender's parent, on the thread the two already share or a new
// one.
type SendRequest struct {
	ID     string   `json:"id"`
	From   Identity `json:"from"`
	To     string   `json:"to,omitempty"`
	Thread string   `json:"thread,omitempty"`
	Kind   Kind     `json:"kind"`
	Urgent bool     `json:"urgent,omitempty"`
	Text   string   `json:"text"`
}

// InboxRequest asks for the caller's recent messages, sent and received, newest first.
type InboxRequest struct {
	From  Identity `json:"from"`
	Limit int      `json:"limit,omitempty"`
}

// ChildrenRequest asks for the sessions whose ParentID is the caller.
type ChildrenRequest struct {
	From Identity `json:"from"`
}

// Child is one child session with its latest completion and progress, if any.
type Child struct {
	Session        Session  `json:"session"`
	LastCompletion *Message `json:"lastCompletion,omitempty"`
	LatestProgress *Message `json:"latestProgress,omitempty"`
}

// ErrorCode names a refusal a client can act on.
type ErrorCode string

const (
	ErrBadRequest ErrorCode = "bad_request"
	ErrProtocol   ErrorCode = "protocol"
	// ErrUnauthorized is a loopback request without the endpoint's bearer token.
	ErrUnauthorized  ErrorCode = "unauthorized"
	ErrUnknownSender ErrorCode = "unknown_sender"
	ErrUnknownTo     ErrorCode = "unknown_recipient"
	// ErrAmbiguous is a title more than one session has; Candidates lists them, to pin with host/title.
	ErrAmbiguous     ErrorCode = "ambiguous_title"
	ErrUnknownThread ErrorCode = "unknown_thread"
	// ErrNotFound is a session or message ID the broker has no record of.
	ErrNotFound    ErrorCode = "not_found"
	ErrTooLarge    ErrorCode = "too_large"
	ErrSelf        ErrorCode = "self"
	ErrUnsupported ErrorCode = "unsupported"
	// ErrInternal is a failure on the answering end; its detail is in that end's log.
	ErrInternal ErrorCode = "internal"
)

// Error is the body of every non-2xx response.
type Error struct {
	Code       ErrorCode `json:"code"`
	Message    string    `json:"message"`
	Candidates []Session `json:"candidates,omitempty"`
}

func (e *Error) Error() string { return e.Message }

// The broker API: what a host's daemon sends the broker. The host mounts the broker's handler
// behind its own authentication (docs/api.md, Broker API).

// PollWait is how long the broker holds a pending poll open before answering with no change.
const PollWait = 25 * time.Second

// VersionHeader carries the broker's change counter on a pending poll's answer. A daemon sends it
// back as since, and the broker answers once the counter has moved past it.
const VersionHeader = "Agentbus-Version"

// Report is a session as its host's daemon reports it: a registration without its handle, and its
// current status.
type Report struct {
	ID       string        `json:"id"`
	Title    string        `json:"title"`
	Group    string        `json:"group,omitempty"`
	Harness  Harness       `json:"harness"`
	ParentID string        `json:"parentId,omitempty"`
	Status   SessionStatus `json:"status"`
}

// Post is a send the daemon has resolved to its sender's session ID.
type Post struct {
	ID     string `json:"id"`
	From   string `json:"from"`
	To     string `json:"to,omitempty"`
	Thread string `json:"thread,omitempty"`
	Kind   Kind   `json:"kind"`
	Urgent bool   `json:"urgent,omitempty"`
	Text   string `json:"text"`
}

// Lookup names the session an inbox or children request is for.
type Lookup struct {
	Session string `json:"session"`
	Limit   int    `json:"limit,omitempty"`
}

// StateUpdate is a delivery result the daemon reports for one message.
type StateUpdate struct {
	State  State  `json:"state"`
	Reason string `json:"reason,omitempty"`
}

// Compatible reports whether a peer speaking version v can talk to this package: the same major
// version, at this minor or the one before.
func Compatible(v string) bool {
	maj, min, ok := splitVersion(v)
	ourMaj, ourMin, _ := splitVersion(ProtocolVersion)
	return ok && maj == ourMaj && (min == ourMin || min == ourMin-1)
}

func splitVersion(v string) (int, int, bool) {
	a, b, ok := strings.Cut(v, ".")
	if !ok {
		return 0, 0, false
	}
	maj, err1 := strconv.Atoi(a)
	min, err2 := strconv.Atoi(b)
	return maj, min, err1 == nil && err2 == nil && maj >= 0 && min >= 0
}
