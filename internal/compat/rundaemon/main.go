// Command rundaemon runs the daemon package standalone for the previous-release test
// (internal/compat). That test copies this file into the previous release's tree and builds it
// there, so it uses only the promised Go API (docs/embedding.md), which both trees share.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/daemon"
	"github.com/awojtas/agentbus/v3/wire"
)

func main() {
	host := flag.String("host", "", "the host's name")
	broker := flag.String("broker", "", "the broker's base URL")
	ids := flag.String("identity-vars", "", "comma-separated identity variables")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err := daemon.Run(ctx, daemon.Config{
		Host:         *host,
		IdentityVars: strings.Split(*ids, ","),
		Broker:       client.NewBroker(&http.Client{Timeout: wire.SendWait + 15*time.Second}, *broker, ""),
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "rundaemon:", err)
		os.Exit(1)
	}
}
