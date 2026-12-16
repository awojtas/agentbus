// Package httpx holds the request and answer handling the broker's and the daemon's HTTP APIs share.
package httpx

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/awojtas/agentbus/v2/wire"
)

// maxBody bounds a request body: a message's text is wire.MaxText, and a host's report of its
// sessions is far smaller than this.
const maxBody = 1 << 20

// Protocol refuses a request whose wire.ProtocolHeader this package can't speak.
func Protocol(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get(wire.ProtocolHeader); !wire.Compatible(v) {
			Error(w, &wire.Error{Code: wire.ErrProtocol,
				Message: "protocol " + v + " isn't supported; this end speaks " + wire.ProtocolVersion})
			return
		}
		h.ServeHTTP(w, r)
	})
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
	case wire.ErrAmbiguous, wire.ErrThreadTurns, wire.ErrMuted, wire.ErrEnded:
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
	v := r.URL.Query().Get("since")
	if v == "" {
		return wire.DefaultStatsPeriod, true
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		Error(w, &wire.Error{Code: wire.ErrBadRequest, Message: "since is a period such as 24h, not " + strconv.Quote(v)})
		return 0, false
	}
	return d, true
}
