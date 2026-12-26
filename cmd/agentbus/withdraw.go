package main

import (
	"context"
	"fmt"
	"io"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

// withdraw takes back a message this session sent that hasn't been delivered. It exits 0 only once
// the message is certain never to arrive.
func (c *cli) withdraw(args []string) int {
	fs := c.flags("withdraw", "<message>")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	if pos[0] == "" {
		return c.usage(fs, "the message's ID is empty")
	}
	unsettled := false
	code = c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		m, err := cl.Withdraw(ctx, wire.WithdrawRequest{ID: pos[0], From: from})
		if err != nil {
			return err
		}
		unsettled = m.State != wire.StateWithdrawn
		if c.json {
			return c.printJSON(m)
		}
		to := m.ToHost + "/" + m.ToTitle
		var out io.Writer = c.stdout
		line := fmt.Sprintf("withdrawn %s · thread %s · %s never gets it", m.ID, m.Thread, to)
		if unsettled {
			out = c.stderr
			fmt.Fprintf(out, "%s's workstation hasn't answered. The request stands: when it does, the message is taken back unless it "+
				"has already been delivered. `agentbus thread %s` shows which\n", to, m.Thread)
			line = fmt.Sprintf("not withdrawn yet: %s · thread %s · %s", m.ID, m.Thread, state(m))
		}
		fmt.Fprintln(out, line)
		return nil
	})
	if code == exitOK && unsettled {
		return exitRefused
	}
	return code
}
