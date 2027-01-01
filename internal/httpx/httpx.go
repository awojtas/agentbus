// Package httpx holds the request and answer handling the broker's and the daemon's HTTP APIs share.
package httpx

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// maxBody bounds a request body: a message's text is wire.MaxText, and a host's report of its
// sessions is far smaller than this.
const maxBody = 1 << 20

// speaksPhrase precedes, in Protocol's refusal, the version the refusing end speaks. Speaks reads it
// back from other releases' refusals, so it can't change.
const speaksPhrase = "this end speaks "

// NoAnswer starts the daemon's error for a broker that never answered, before the cause.
const NoAnswer = "the broker didn't answer: "

// Protocol refuses a request whose wire.ProtocolHeader this package can't speak.
func Protocol(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get(wire.ProtocolHeader); !wire.Compatible(v) {
			Error(w, &wire.Error{Code: wire.ErrProtocol,
				Message: "protocol " + v + " isn't supported; " + speaksPhrase + wire.ProtocolVersion})
			return
		}
		h.ServeHTTP(w, r)
	})
}

// Speaks is the protocol spoken by the end that sent msg, Protocol's refusal, or "" when msg doesn't
// say.
func Speaks(msg string) string {
	_, v, _ := strings.Cut(msg, speaksPhrase)
	if _, _, ok := SplitVersion(v); !ok {
		return ""
	}
	return v
}

// Older reports whether protocol a is older than b. It is false when either isn't a version.
func Older(a, b string) bool {
	aMaj, aMin, ok1 := SplitVersion(a)
	bMaj, bMin, ok2 := SplitVersion(b)
	return ok1 && ok2 && (aMaj < bMaj || aMaj == bMaj && aMin < bMin)
}

// SplitVersion splits a protocol version, "major.minor".
func SplitVersion(v string) (maj, min int, ok bool) {
	a, b, ok := strings.Cut(v, ".")
	maj, err1 := strconv.Atoi(a)
	min, err2 := strconv.Atoi(b)
	return maj, min, ok && err1 == nil && err2 == nil && maj >= 0 && min >= 0
}

// Decode reads r's JSON body into v, answering 400 itself and returning false when it can't.
func Decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			Error(w, &wire.Error{Code: wire.ErrTooLarge, Message: "request body is too large"})
		} else {
			Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "malformed request: " + err.Error()})
		}
		return false
	}
	if _, err := dec.Token(); err != io.EOF {
		Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "malformed request: trailing data"})
		return false
	}
	return true
}

// JSON writes v with status.
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// Error answers err: a *wire.Error with the status its code means, anything else as a 500 whose
// detail goes to the log rather than to the caller.
func Error(w http.ResponseWriter, err error) {
	var e *wire.Error
	if !errors.As(err, &e) {
		slog.Error("agentbus: internal error", "err", err)
		e = &wire.Error{Code: wire.ErrInternal, Message: "internal error"}
	}
	JSON(w, Status(e.Code), e)
}

// Status is the HTTP status for a refusal's code.
func Status(c wire.ErrorCode) int {
	switch c {
	case wire.ErrBadRequest, wire.ErrProtocol, wire.ErrSelf:
		return http.StatusBadRequest
	case wire.ErrUnauthorized:
		return http.StatusUnauthorized
	case wire.ErrUnknownSender, wire.ErrNotPerson:
		return http.StatusForbidden
	case wire.ErrUnknownTo, wire.ErrUnknownThread, wire.ErrNotFound:
		return http.StatusNotFound
	case wire.ErrAmbiguous, wire.ErrThreadTurns, wire.ErrMuted, wire.ErrEnded, wire.ErrTooLate:
		return http.StatusConflict
	case wire.ErrTooLarge:
		return http.StatusRequestEntityTooLarge
	case wire.ErrQueueFull, wire.ErrSenderRate, wire.ErrPairRate:
		return http.StatusTooManyRequests
	case wire.ErrUnsupported:
		return http.StatusNotImplemented
	}
	return http.StatusInternalServerError
}

// Since reads the since query parameter of a stats request, a Go duration, answering a malformed or
// non-positive one itself. It is wire.DefaultStatsPeriod when left out.
func Since(w http.ResponseWriter, r *http.Request) (time.Duration, bool) {
	return period(w, r.URL.Query(), "since")
}

// ThreadList is what a request to list threads asks for, its limit aside.
type ThreadList struct {
	wire.ThreadFilter
	// Before is the cursor of the page asked for, unchecked.
	Before string
	// Failed, when it isn't 0, is the period to list the failed messages of, instead of threads.
	Failed time.Duration
	// Queued asks for the messages still queued, instead of threads.
	Queued bool
}

// Threads reads the query parameters of a request to list threads, answering a malformed period, or
// a filter that failed or queued doesn't take, itself.
func Threads(w http.ResponseWriter, r *http.Request) (ThreadList, bool) {
	q := r.URL.Query()
	l := ThreadList{Before: q.Get("before"),
		ThreadFilter: wire.ThreadFilter{Session: q.Get("session"), Text: q.Get("text"), Group: q.Get("group")}}
	ok := true
	if q.Has("noReply") {
		if l.NoReply, ok = period(w, q, "noReply"); !ok {
			return l, false
		}
	}
	if q.Has("failed") {
		if l.Text != "" || l.Group != "" || l.NoReply != 0 {
			Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "failed doesn't go with text, group or noReply"})
			return l, false
		}
		l.Failed, ok = period(w, q, "failed")
	}
	if ok && q.Has("queued") {
		if q.Get("queued") != "true" {
			Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "queued is true or left out, not " + strconv.Quote(q.Get("queued"))})
			return l, false
		}
		if l.Text != "" || l.Group != "" || l.NoReply != 0 || l.Failed != 0 {
			Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "queued doesn't go with text, group, noReply or failed"})
			return l, false
		}
		l.Queued = true
	}
	return l, ok
}

// period reads the query parameter name, a Go duration, answering a malformed or non-positive one
// itself. It is wire.DefaultStatsPeriod when empty.
func period(w http.ResponseWriter, q url.Values, name string) (time.Duration, bool) {
	v := q.Get(name)
	if v == "" {
		return wire.DefaultStatsPeriod, true
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: name + " is a period such as 24h, not " + strconv.Quote(v)})
		return 0, false
	}
	return d, true
}
