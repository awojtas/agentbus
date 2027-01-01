package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

// stats prints how the agents' messages over a period fared: the measures in docs/vision.md.
func (c *cli) stats(args []string) int {
	fs := c.flags("stats", "[--since 24h]")
	since := fs.Duration("since", wire.DefaultStatsPeriod, "the period to report on, ending now")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	if *since <= 0 {
		return c.usage(fs, "--since is a period such as 24h or 168h")
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		st, err := cl.Stats(ctx, *since)
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(st)
		}
		a, m := st.Asks, st.Messages
		replies := "no replies"
		if a.Answered > 0 {
			replies = fmt.Sprintf("median %s, 90th percentile %s", seconds(a.ReplyMedianSeconds), seconds(a.ReplyP90Seconds))
		}
		fmt.Fprintf(c.stdout, "%s to %s\n", st.Since.Local().Format(when), st.Until.Local().Format(when))
		// The broker counts from where its history starts, so the line above alone would read as the
		// period asked for.
		if h := st.History; h != nil && st.Until.Add(-*since).Before(h.Since) {
			fmt.Fprintf(c.stdout, "history:     %s; the period before that isn't held\n", historySince(h))
		}
		fmt.Fprintf(c.stdout, "threads:     %d started, %d got a reply, %d with no reply\n", a.Asked, a.Answered, a.Unanswered)
		fmt.Fprintf(c.stdout, "reply time:  %s\n", replies)
		if d := st.Delivery; d != nil {
			delivery := "no deliveries"
			if m.Delivered > 0 {
				delivery = fmt.Sprintf("median %s, 90th percentile %s, longest %s",
					seconds(d.WaitMedianSeconds), seconds(d.WaitP90Seconds), seconds(d.WaitLongestSeconds))
			}
			fmt.Fprintf(c.stdout, "delivery:    %s\n", delivery)
		}
		fmt.Fprintf(c.stdout, "messages:    %d sent: %d delivered, %d queued, %d held, %d unconfirmed, %d failed, %d muted, %d withdrawn\n",
			m.Sent, m.Delivered, m.Queued, m.Held, m.Unconfirmed, m.Failed, m.Muted, m.Withdrawn)
		unreached := "not reported: the broker or daemon is older than protocol 2.7"
		if u := st.Unreached; u != nil {
			unreached = fmt.Sprintf("%d sends reached no one: %d unknown title, %d ambiguous title, %d unknown role, %d ambiguous role",
				u.UnknownTitle+u.AmbiguousTitle+u.UnknownRole+u.AmbiguousRole, u.UnknownTitle, u.AmbiguousTitle, u.UnknownRole, u.AmbiguousRole)
		}
		fmt.Fprintf(c.stdout, "unreached:   %s\n", unreached)
		fmt.Fprintf(c.stdout, "a person:    %d messages posted\n", st.PersonMessages)
		if a.Unanswered > 0 {
			fmt.Fprintf(c.stdout, "no reply:    %s lists them\n", threadsCommand(wire.ThreadFilter{NoReply: *since}, 0))
		}
		if m.Queued > 0 {
			// Not "lists them": that list isn't held to the period.
			fmt.Fprintln(c.stdout, "queued:      agentbus threads --queued lists every message still waiting, oldest first")
		}
		if m.Failed > 0 {
			fmt.Fprintf(c.stdout, "failed:      %s lists them\n", failedCommand(*since, "", 0))
		}
		return nil
	})
}

const when = "2006-01-02 15:04"

// historySince says where the broker's history starts.
func historySince(h *wire.History) string {
	s := "since " + h.Since.Local().Format(when)
	if h.Upgraded {
		s += " (its database is older than the broker's record of its start)"
	}
	return s
}

// period is a period as a person types it: 72h or 1h30m, not 72h0m0s.
func period(d time.Duration) string {
	return seconds(d.Seconds())
}

// seconds is a reply time or a wait as a person reads it: 20s, 1m30s, 2h, or 350ms under a second.
func seconds(s float64) string {
	d := time.Duration(s * float64(time.Second))
	if d < time.Second {
		return d.Round(time.Millisecond).String()
	}
	out := d.Round(time.Second).String()
	if strings.HasSuffix(out, "m0s") {
		out = strings.TrimSuffix(out, "0s")
	}
	if strings.HasSuffix(out, "h0m") {
		out = strings.TrimSuffix(out, "0m")
	}
	return out
}
