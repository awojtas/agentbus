// Package wire holds the types the CLI, the daemon and the broker exchange. The contracts that use
// them are in docs/api.md.
package wire

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// ProtocolVersion is sent as the Agentbus-Protocol header on every request. A server accepts its own
// major version at its own minor or the one before, so the package and its hosts can update apart.
const ProtocolVersion = "2.15"

// ProtocolHeader carries ProtocolVersion.
const ProtocolHeader = "Agentbus-Protocol"

// MaxText bounds a message's text in bytes.
const MaxText = 16 << 10

// MaxQueued bounds how many messages one recipient can have in state queued; a send past it is
// refused with ErrQueueFull.
const MaxQueued = 100

// MaxName bounds a session's ID, title, group, purpose and each of its roles, in bytes.
const MaxName = 200

// MaxRoles bounds how many roles one session has.
const MaxRoles = 16

// MaxSubagents bounds how many subagents one registration lists.
const MaxSubagents = 256

// SendWait is how long a send waits for its delivery result before reporting the message as queued.
const SendWait = 30 * time.Second

type Harness string

const (
	HarnessClaude   Harness = "claude"
	HarnessCodex    Harness = "codex"
	HarnessOpenCode Harness = "opencode"
	HarnessOther    Harness = "other"
)

// KnownHarness reports whether h is a harness agentbus registers.
func KnownHarness(h Harness) bool {
	switch h {
	case HarnessClaude, HarnessCodex, HarnessOpenCode, HarnessOther:
		return true
	}
	return false
}

type SessionStatus string

const (
	StatusIdle SessionStatus = "idle"
	StatusBusy SessionStatus = "busy"
	// StatusGone is a session whose process has exited; it stays listed so its threads still resolve.
	StatusGone SessionStatus = "gone"
)

// Session is a registered session as the broker lists it.
type Session struct {
	ID    string   `json:"id"`
	Host  string   `json:"host"`
	Title string   `json:"title"`
	Group string   `json:"group,omitempty"`
	Roles []string `json:"roles,omitempty"`
	// Purpose is Registration.Purpose.
	Purpose string        `json:"purpose,omitempty"`
	Harness Harness       `json:"harness"`
	Status  SessionStatus `json:"status"`
	// Waiting is a busy session stopped on a person's answer, such as a permission prompt. Only Claude
	// Code says so; another harness's session is only busy.
	Waiting  bool      `json:"waiting,omitempty"`
	LastSeen time.Time `json:"lastSeen"`
	// Unheard is a session that hasn't ended but whose host has stopped reporting, so Status is only
	// what it last was. The broker sets it, since LastSeen is by the broker's clock.
	Unheard bool `json:"unheard,omitempty"`
	// Muted is a session a person has muted: it can't send, and no other session can send to it.
	Muted bool `json:"muted,omitempty"`
	// Subagents is Registration.Subagents. Only a daemon gives it, for its own host's sessions.
	Subagents []string `json:"subagents,omitempty"`
}

// Speaks reports whether a command whose session identity is id speaks for the session: it is the
// session's own, or one of its subagents'.
func (s Session) Speaks(id string) bool { return s.ID == id || slices.Contains(s.Subagents, id) }

// Registration is what a session's hook or plugin sends its host's daemon. Registering again with
// the same ID replaces the earlier registration, handle included. Roles are what the host or the
// session says it does, such as "ci-engineer"; agentbus attaches no meaning to them beyond matching
// a send's Role.
type Registration struct {
	ID    string   `json:"id"`
	Title string   `json:"title"`
	Group string   `json:"group,omitempty"`
	Roles []string `json:"roles,omitempty"`
	// Purpose is one line on what the session is working on, for agents choosing whom to message.
	Purpose string  `json:"purpose,omitempty"`
	Harness Harness `json:"harness"`
	Handle  Handle  `json:"handle"`
	// Subagents are the IDs of the sessions whose commands speak for this one, for a harness that gives
	// a subagent's commands an ID of their own. The broker never sees them.
	Subagents []string `json:"subagents,omitempty"`
}

// Handle is how the daemon reaches a session. It stays on the session's host: the broker never
// stores it.
type Handle struct {
	ClaudeSocket string `json:"claudeSocket,omitempty"`
	ClaudeToken  string `json:"claudeToken,omitempty"`
	PID          int    `json:"pid,omitempty"`
	CodexThread  string `json:"codexThread,omitempty"`
	// CodexRollout is the thread's rollout file, where its turns and delivered messages show.
	CodexRollout string `json:"codexRollout,omitempty"`
	// OpenCodeSession is an OpenCode session's ID; PID is then the OpenCode process holding it.
	OpenCodeSession string `json:"openCodeSession,omitempty"`
	// OpenCodeService marks PID as OpenCode 2's shared background service, which holds the same
	// sessions once it has restarted.
	OpenCodeService bool `json:"openCodeService,omitempty"`
	// Pane is unread; it stays because it's on the wire.
	Pane string `json:"pane,omitempty"`
}

// Kind is a message's kind. There is one; the field stays on the wire because senders from before
// it was the only one always send it.
type Kind string

const KindMessage Kind = "message"

type State string

const (
	StateQueued    State = "queued"
	StateDelivered State = "delivered"
	// StateHeld is waiting on the recipient's owner to approve it (Claude Code's hold).
	StateHeld        State = "held"
	StateFailed      State = "failed"
	StateUnconfirmed State = "unconfirmed"
	// StateWithdrawn is a message its sender took back before it was delivered. Only the recipient's
	// daemon settles that, so it never arrives.
	StateWithdrawn State = "withdrawn"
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
	Text      string    `json:"text"`
	State     State     `json:"state"`
	Reason    string    `json:"reason,omitempty"`
	Sent      time.Time `json:"sent"`
	Updated   time.Time `json:"updated"`
	// Person marks a message a person posted into the thread. It has no From or FromHost, and its
	// FromTitle is "person".
	Person bool `json:"person,omitempty"`
	// Picked is how many live sessions a send by role chose its recipient from, when more than one
	// had the role; the broker's answer to the send carries it, and no stored copy of the message does.
	Picked int `json:"picked,omitempty"`
	// Withdrawing marks a queued message its sender has asked to take back, until the recipient's daemon
	// says whether it was in time.
	Withdrawing bool `json:"withdrawing,omitempty"`
}

// Identity is the environment a CLI found itself in: the values of the variables the daemon's
// config names (Config.IdentityVars). The daemon resolves it to a session ID.
type Identity map[string]string

// Session is the session ID id names: the value of the first of vars that is set.
func (id Identity) Session(vars []string) string {
	for _, v := range vars {
		if id[v] != "" {
			return id[v]
		}
	}
	return ""
}

// Config is what the daemon tells a client about itself.
type Config struct {
	Protocol string `json:"protocol"`
	// Release is the agentbus release the daemon was built from, or "dev" when its build doesn't
	// know. A daemon from before it reported one leaves it out.
	Release      string   `json:"release,omitempty"`
	Host         string   `json:"host"`
	IdentityVars []string `json:"identityVars"`
}

// SendRequest asks the daemon to send a message. To is a title or host/title for a new thread, or
// Role starts one with the live session, other than the sender, that has that role, within Group
// when it is set. Thread instead replies on an existing one, to its other participant.
type SendRequest struct {
	ID     string   `json:"id"`
	From   Identity `json:"from"`
	To     string   `json:"to,omitempty"`
	Role   string   `json:"role,omitempty"`
	Group  string   `json:"group,omitempty"`
	Thread string   `json:"thread,omitempty"`
	Kind   Kind     `json:"kind"`
	Text   string   `json:"text"`
}

// WithdrawRequest asks the daemon to take back message ID, which From sent and which is still queued.
type WithdrawRequest struct {
	ID   string   `json:"id"`
	From Identity `json:"from"`
}

// InboxRequest asks for the caller's recent messages, sent and received, newest first.
type InboxRequest struct {
	From  Identity `json:"from"`
	Limit int      `json:"limit,omitempty"`
}

// DeliveryPoll is a harness plugin asking its daemon for a message to hand one of its sessions.
// PID is the harness process the plugin runs in, and Idle lists the sessions it holds that are idle
// now; a session it registered under PID and leaves out is busy.
type DeliveryPoll struct {
	PID  int      `json:"pid"`
	Idle []string `json:"idle"`
}

// Delivery is a message for a plugin to hand its session Session, as Text, the prompt to give it.
type Delivery struct {
	ID      string `json:"id"`
	Session string `json:"session"`
	Text    string `json:"text"`
}

// DeliveryResult is what a plugin reports for a Delivery: StateDelivered, StateFailed with the
// reason, or StateQueued to hand it back undelivered because the session is no longer idle.
type DeliveryResult struct {
	ID     string `json:"id"`
	State  State  `json:"state"`
	Reason string `json:"reason,omitempty"`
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
	// ErrAmbiguous is a title, or a role, more than one session has; Candidates lists them, to pin
	// with host/title.
	ErrAmbiguous     ErrorCode = "ambiguous_title"
	ErrUnknownThread ErrorCode = "unknown_thread"
	// ErrNotFound is a session or message ID the broker has no record of.
	ErrNotFound    ErrorCode = "not_found"
	ErrTooLarge    ErrorCode = "too_large"
	ErrSelf        ErrorCode = "self"
	ErrUnsupported ErrorCode = "unsupported"
	// ErrQueueFull is a recipient that already has MaxQueued messages waiting to be delivered.
	ErrQueueFull ErrorCode = "queue_full"
	// ErrSenderRate is a sender that has sent as many messages in the last minute as the broker allows.
	ErrSenderRate ErrorCode = "sender_rate_limited"
	// ErrPairRate is two sessions that have exchanged, both ways, as many messages in the last minute
	// as the broker allows.
	ErrPairRate ErrorCode = "pair_rate_limited"
	// ErrThreadTurns is a reply on a thread that already holds as many messages as the broker allows.
	ErrThreadTurns ErrorCode = "thread_turn_limit"
	// ErrMuted is a send on a thread a person has muted, or from or to a session they have muted.
	ErrMuted ErrorCode = "muted"
	// ErrNotPerson is a post or a mute from a process whose environment names a registered session:
	// those are a person's, not an agent's.
	ErrNotPerson ErrorCode = "not_a_person"
	// ErrEnded is a reply, or a person's post, to a session that has ended. Candidates lists the live
	// sessions to start a new thread with instead: one with its host and title, and those in its group
	// that share a role with it.
	ErrEnded ErrorCode = "session_ended"
	// ErrTooLate is a withdrawal of a message that is no longer queued, such as one already delivered.
	ErrTooLate ErrorCode = "too_late"
	// ErrInternal is a failure on the answering end; its detail is in that end's log.
	ErrInternal ErrorCode = "internal"
)

// Error is the body of every non-2xx response.
type Error struct {
	Code       ErrorCode `json:"code"`
	Message    string    `json:"message"`
	Candidates []Session `json:"candidates,omitempty"`
	// Status is the HTTP status the client read the error from, 0 for one it didn't read. It isn't
	// sent: a proxy's answer has no Code, and only its status tells what became of the request.
	Status int `json:"-"`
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
	ID      string        `json:"id"`
	Title   string        `json:"title"`
	Group   string        `json:"group,omitempty"`
	Roles   []string      `json:"roles,omitempty"`
	Purpose string        `json:"purpose,omitempty"`
	Harness Harness       `json:"harness"`
	Status  SessionStatus `json:"status"`
	// Waiting is Session.Waiting.
	Waiting bool `json:"waiting,omitempty"`
}

// Post is a send the daemon has resolved to its sender's session ID.
type Post struct {
	ID     string `json:"id"`
	From   string `json:"from"`
	To     string `json:"to,omitempty"`
	Role   string `json:"role,omitempty"`
	Group  string `json:"group,omitempty"`
	Thread string `json:"thread,omitempty"`
	Kind   Kind   `json:"kind"`
	Text   string `json:"text"`
}

// Lookup names the session an inbox request is for.
type Lookup struct {
	Session string `json:"session"`
	Limit   int    `json:"limit,omitempty"`
}

// Withdrawal names the session a withdrawal is for, which must be the message's sender.
type Withdrawal struct {
	From string `json:"from"`
}

// StateUpdate is a delivery result the daemon reports for one message.
type StateUpdate struct {
	State  State  `json:"state"`
	Reason string `json:"reason,omitempty"`
}

// Person is the FromTitle of a message a person posted.
const Person = "person"

// MaxThreadPage bounds how many threads one list answers, and how many messages one thread's
// answer holds.
const MaxThreadPage = 500

// MaxSearch bounds ThreadFilter.Text, in bytes.
const MaxSearch = 1000

// ThreadFilter narrows a list of threads to those every field that is set keeps. It is sent as the
// list's query parameters, not as JSON.
type ThreadFilter struct {
	// Session is a session either end is: its ID, title or host/title.
	Session string
	// Text is in one of the thread's messages, ignoring case for ASCII letters only.
	Text string
	// Group is the group either session is in.
	Group string
	// NoReply, when it isn't 0, keeps the threads started in this period, ending now, that have no
	// reply: those Stats counts as AskStats.Unanswered.
	NoReply time.Duration
}

// Party is one of a thread's two sessions, as the broker last saw it.
type Party struct {
	ID    string `json:"id"`
	Host  string `json:"host"`
	Title string `json:"title"`
	Muted bool   `json:"muted,omitempty"`
}

// Thread is a conversation between two sessions, as a person sees it in a list.
type Thread struct {
	ID string `json:"id"`
	// A started the thread and B was its first recipient.
	A        Party     `json:"a"`
	B        Party     `json:"b"`
	Messages int       `json:"messages"`
	Muted    bool      `json:"muted,omitempty"`
	Created  time.Time `json:"created"`
	// Last is the thread's newest message.
	Last Message `json:"last"`
	// Queued is set only in a list of queued messages, where Last is the message it is about.
	Queued *Queued `json:"queued,omitempty"`
}

// Queued is how long a message still queued has waited, by the broker's clock, and its recipient as
// the broker last heard of it.
type Queued struct {
	AgeSeconds float64 `json:"ageSeconds"`
	Recipient  Session `json:"recipient"`
}

// ThreadPage is one page of threads, newest activity first. Next, when set, is the before that
// gets the page after it.
type ThreadPage struct {
	Threads []Thread `json:"threads"`
	Next    string   `json:"next,omitempty"`
	// History is absent when the broker, or the daemon passing the page on, is from a release before
	// it reported one.
	History *History `json:"history,omitempty"`
}

// ThreadView is one thread with its messages, oldest first.
type ThreadView struct {
	Thread   Thread    `json:"thread"`
	Messages []Message `json:"messages"`
}

// PersonPost is a person's message into a thread, to the participant To names (an ID, title or
// host/title), or to both when To is empty. With both, the messages' IDs are ID-1 and ID-2, in the
// order of the thread's A and B.
type PersonPost struct {
	ID   string `json:"id"`
	To   string `json:"to,omitempty"`
	Text string `json:"text"`
}

// PersonPostRequest is a PersonPost sent through a daemon, which refuses it with ErrNotPerson when
// From names a session registered there.
type PersonPostRequest struct {
	ID   string   `json:"id"`
	From Identity `json:"from"`
	To   string   `json:"to,omitempty"`
	Text string   `json:"text"`
}

// Mute mutes, or with Muted false unmutes, exactly one of a thread or a session, which Session
// names by ID, title or host/title.
type Mute struct {
	Thread  string `json:"thread,omitempty"`
	Session string `json:"session,omitempty"`
	Muted   bool   `json:"muted"`
}

// MuteRequest is a Mute sent through a daemon, refused as a PersonPostRequest is.
type MuteRequest struct {
	From    Identity `json:"from"`
	Thread  string   `json:"thread,omitempty"`
	Session string   `json:"session,omitempty"`
	Muted   bool     `json:"muted"`
}

// ValidRoles reports why roles can't be a session's: more than MaxRoles, or one empty or longer than
// MaxName.
func ValidRoles(roles []string) error {
	if len(roles) > MaxRoles {
		return fmt.Errorf("a session has at most %d roles", MaxRoles)
	}
	for _, r := range roles {
		if r == "" || len(r) > MaxName {
			return fmt.Errorf("a role is 1 to %d bytes", MaxName)
		}
	}
	return nil
}

// ValidPurpose reports why purpose can't be a session's: longer than MaxName, or more than one line
// of printable text, which would break up a list of sessions.
func ValidPurpose(purpose string) error {
	if len(purpose) > MaxName || !utf8.ValidString(purpose) || strings.ContainsFunc(purpose, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return fmt.Errorf("a purpose is one line of at most %d bytes", MaxName)
	}
	return nil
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

// DefaultStatsPeriod is the period a stats request without one covers.
const DefaultStatsPeriod = 24 * time.Hour

// Stats is how the agents' messages sent from Since to Until fared. It holds counts and times only:
// no message's text, and no session's or thread's name.
type Stats struct {
	Since    time.Time    `json:"since"`
	Until    time.Time    `json:"until"`
	Messages MessageStats `json:"messages"`
	Asks     AskStats     `json:"asks"`
	// Delivery is absent when the broker, or the daemon passing the report on, is from a release before
	// it reported one.
	Delivery *DeliveryStats `json:"delivery,omitempty"`
	// PersonMessages is how many messages a person posted; a post to both of a thread's sessions is
	// two. They count in neither Messages nor Asks.
	PersonMessages int `json:"personMessages"`
	// Unreached is absent when the broker, or the daemon passing the report on, is older than protocol 2.7.
	Unreached *UnreachedStats `json:"unreached,omitempty"`
	// History is absent when the broker, or the daemon passing the report on, is from a release before
	// it reported one.
	History *History `json:"history,omitempty"`
}

// History is how far back the broker's database goes: it holds nothing sent before Since. A database
// the broker created on a new volume, a moved host or after its file was deleted starts its history
// then, and a report on a period that reaches further back covers only what it holds.
type History struct {
	Since time.Time `json:"since"`
	// Upgraded says the database predates the broker recording when it was created, so Since is when
	// the broker was upgraded to record it, or the oldest message or hour of unreached sends it holds if
	// that is earlier, and the database may be older.
	Upgraded bool `json:"upgraded,omitempty"`
}

// UnreachedStats counts the sends the broker refused because what they named was no live session,
// unknown_recipient, or more than one, ambiguous_title, split by whether a send named a title or a
// role. Counted by the hour: a period counts the whole of each hour it overlaps.
type UnreachedStats struct {
	UnknownTitle   int `json:"unknownTitle"`
	AmbiguousTitle int `json:"ambiguousTitle"`
	UnknownRole    int `json:"unknownRole"`
	AmbiguousRole  int `json:"ambiguousRole"`
}

// MessageStats counts the agents' messages sent in the period by the state each is in now.
type MessageStats struct {
	Sent        int `json:"sent"`
	Delivered   int `json:"delivered"`
	Queued      int `json:"queued"`
	Held        int `json:"held"`
	Unconfirmed int `json:"unconfirmed"`
	// Failed leaves out Muted: the messages that failed because a person muted their thread or a
	// session before they were delivered.
	Failed int `json:"failed"`
	Muted  int `json:"muted"`
	// Withdrawn is zero from a broker or daemon older than protocol 2.14, which has none.
	Withdrawn int `json:"withdrawn"`
}

// DeliveryStats is how long the agents' messages sent in the period and now delivered waited, from
// when each was sent. In seconds; the figures are absent when nothing was delivered.
type DeliveryStats struct {
	WaitMedianSeconds  float64 `json:"waitMedianSeconds,omitempty"`
	WaitP90Seconds     float64 `json:"waitP90Seconds,omitempty"`
	WaitLongestSeconds float64 `json:"waitLongestSeconds,omitempty"`
}

// AskStats counts the threads started in the period, whether or not each asked for anything. One is
// Answered once its first message's recipient sends on it; the reply time runs from the first message
// to that reply. Unanswered is every other one, so it isn't a count of questions ignored: many need no
// reply, some first messages never arrived, and an answer sent on a new thread isn't seen.
type AskStats struct {
	Asked      int `json:"asked"`
	Answered   int `json:"answered"`
	Unanswered int `json:"unanswered"`
	// The reply times' median and 90th percentile, in seconds; absent when no thread got a reply.
	ReplyMedianSeconds float64 `json:"replyMedianSeconds,omitempty"`
	ReplyP90Seconds    float64 `json:"replyP90Seconds,omitempty"`
}
