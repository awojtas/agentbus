package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/internal/httpx"
	"github.com/awojtas/agentbus/v3/internal/standalone"
	"github.com/awojtas/agentbus/v3/wire"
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
		return httpx.Speaks(we.Message)
	}
	return ""
}

// protocolMismatch is the one line that says which of this CLI and a daemon speaking daemon is
// older and what to update. It is "" when the daemon accepts this CLI, so the refusal is someone
// else's (the broker's, passed on), or when daemon isn't a version, so the refusal stays as worded.
func protocolMismatch(daemon string) string {
	if _, _, ok := httpx.SplitVersion(daemon); !ok || accepts(daemon, wire.ProtocolVersion) {
		return ""
	}
	if httpx.Older(daemon, wire.ProtocolVersion) {
		return fmt.Sprintf("the daemon speaks protocol %s, older than this CLI's %s: update what runs the daemon "+
			"(its host, or run agentbus setup again with a newer agentbus), or use a CLI that speaks %s",
			daemon, wire.ProtocolVersion, daemon)
	}
	return fmt.Sprintf("this CLI speaks protocol %s, older than the daemon's %s: update this CLI to the daemon's release",
		wire.ProtocolVersion, daemon)
}

// accepts reports whether a server speaking server takes a caller speaking caller, by
// wire.Compatible's rule seen from the server: the same major, at its minor or the one before.
func accepts(server, caller string) bool {
	sMaj, sMin, ok1 := httpx.SplitVersion(server)
	cMaj, cMin, ok2 := httpx.SplitVersion(caller)
	return ok1 && ok2 && sMaj == cMaj && (cMin == sMin || cMin == sMin-1)
}

// brokerProblem is the one line that says why the broker failed a caller speaking protocol speaks,
// and what to fix on which machine. err is the caller's own, or a daemon's account of its own. url is
// the broker the workstation joined, or "" where a host runs the daemon: agentbus setup manages
// neither end there, so the advice leaves it out.
func brokerProblem(err error, speaks, url string) string {
	hosted := url == ""
	broker := "the broker"
	if !hosted {
		broker += " at " + url
	}
	var we *wire.Error
	errors.As(err, &we)
	cause := strings.TrimPrefix(err.Error(), httpx.NoAnswer)
	switch {
	case we != nil && we.Code == wire.ErrProtocol:
		theirs := httpx.Speaks(we.Message)
		switch {
		case httpx.Older(theirs, speaks):
			fix := "upgrade agentbus on the broker's machine first"
			if hosted {
				fix = "update the broker first"
			}
			return fmt.Sprintf("%s speaks protocol %s, older than this workstation's %s: %s", broker, theirs, speaks, fix)
		case httpx.Older(speaks, theirs):
			fix := "upgrade agentbus on this workstation"
			if hosted {
				fix = "update what runs the daemon"
			}
			return fmt.Sprintf("%s speaks protocol %s, newer than this workstation's %s: %s", broker, theirs, speaks, fix)
		}
		return fmt.Sprintf("%s refused this workstation's protocol %s: %s", broker, speaks, we.Message)
	case we != nil && we.Code == wire.ErrUnauthorized, strings.Contains(cause, standalone.ErrCertificate.Error()):
		if hosted {
			return fmt.Sprintf("%s refused the daemon (%s): check the broker token given to what runs the daemon", broker, cause)
		}
		return fmt.Sprintf("%s didn't take this workstation's token (%s): run `agentbus setup` on the broker's machine for the "+
			"current token, then `agentbus setup workstation <token>` here", broker, cause)
	case we != nil && we.Code == "":
		// A proxy, or another server at that address, answered.
		return fmt.Sprintf("can't reach %s, something else answered for it (%v): check the broker is up and its address is right", broker, err)
	case we != nil && !strings.HasPrefix(we.Message, httpx.NoAnswer):
		return fmt.Sprintf("%s answered with an error: %v", broker, err)
	}
	fix := "check the broker is up"
	if !hosted {
		fix = "check it is running, that its machine's name resolves here, and that the firewall there lets its port through"
	}
	return fmt.Sprintf("can't reach %s (%s): %s", broker, cause, fix)
}

// joinedURL is the broker cfg's daemon joined with agentbus setup, or "" when a host runs the
// daemon. A join can be left over from before a host took over, so the daemon must also read only
// the identity variables a standalone one does.
func joinedURL(cfg wire.Config) string {
	for _, v := range cfg.IdentityVars {
		if !slices.Contains(standalone.IdentityVars, v) {
			return ""
		}
	}
	joined, err := standalone.LoadDaemon()
	if err != nil || joined.Host != cfg.Host {
		return ""
	}
	return joined.URL
}
