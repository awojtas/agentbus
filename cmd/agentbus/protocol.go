package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/awojtas/agentbus/v2/client"
	"github.com/awojtas/agentbus/v2/wire"
)

// daemonProtocol is the protocol the daemon speaks, from /v1/config, which a daemon answers whatever
// the caller speaks. A daemon from before that refuses it too, and its refusal names its protocol.
// It returns "" when neither says.
func daemonProtocol(ctx context.Context, cl *client.Client) string {
	cfg, err := cl.Config(ctx)
	if err == nil {
		return cfg.Protocol
	}
	var we *wire.Error
	if errors.As(err, &we) && we.Code == wire.ErrProtocol {
		// httpx.Protocol's refusal: "protocol X isn't supported; this end speaks Y".
		if _, v, ok := strings.Cut(we.Message, "this end speaks "); ok {
			if _, _, ok := splitProtocol(v); ok {
				return v
			}
		}
	}
	return ""
}

// protocolMismatch is the one line that says which of this CLI and a daemon speaking daemon is
// older and what to update. It is "" when the daemon accepts this CLI, so the refusal is someone
// else's (the broker's, passed on), or when daemon isn't a version, so the refusal stays as worded.
func protocolMismatch(daemon string) string {
	dMaj, dMin, ok := splitProtocol(daemon)
	if !ok || accepts(daemon, wire.ProtocolVersion) {
		return ""
	}
	cMaj, cMin, _ := splitProtocol(wire.ProtocolVersion)
	if dMaj < cMaj || dMaj == cMaj && dMin < cMin {
		return fmt.Sprintf("the daemon speaks protocol %s, older than this CLI's %s: update what runs the daemon "+
			"(its host, or run agentbus daemon install again with a newer agentbus), or use a CLI that speaks %s",
			daemon, wire.ProtocolVersion, daemon)
	}
	return fmt.Sprintf("this CLI speaks protocol %s, older than the daemon's %s: update this CLI to the daemon's release",
		wire.ProtocolVersion, daemon)
}

// accepts reports whether a server speaking server takes a caller speaking caller, by
// wire.Compatible's rule seen from the server: the same major, at its minor or the one before.
func accepts(server, caller string) bool {
	sMaj, sMin, ok1 := splitProtocol(server)
	cMaj, cMin, ok2 := splitProtocol(caller)
	return ok1 && ok2 && sMaj == cMaj && (cMin == sMin || cMin == sMin-1)
}

func splitProtocol(v string) (int, int, bool) {
	a, b, ok := strings.Cut(v, ".")
	maj, err1 := strconv.Atoi(a)
	min, err2 := strconv.Atoi(b)
	return maj, min, ok && err1 == nil && err2 == nil && maj >= 0 && min >= 0
}
