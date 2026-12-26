package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/internal/standalone"
)

const keepUsage = "how long to keep a thread after its last message, in days (90d) or as 720h; 0 keeps everything"

// keepFlag is a retention period, written in whole days, which time.ParseDuration doesn't take, or
// as a Go duration.
type keepFlag time.Duration

func (k keepFlag) String() string {
	const day = 24 * time.Hour
	if d := time.Duration(k); d%day == 0 {
		return strconv.FormatInt(int64(d/day), 10) + "d"
	}
	return time.Duration(k).String()
}

func (k keepFlag) MarshalText() ([]byte, error) { return []byte(k.String()), nil }

func (k *keepFlag) UnmarshalText(b []byte) error { return k.Set(string(b)) }

func (k *keepFlag) Set(s string) error {
	d, err := time.ParseDuration(s)
	if days, ok := strings.CutSuffix(s, "d"); ok {
		var n int64
		n, err = strconv.ParseInt(days, 10, 64)
		d = time.Duration(n) * 24 * time.Hour
		if err == nil && (n < 0 || n > math.MaxInt64/int64(24*time.Hour)) {
			err = errors.New("out of range")
		}
	}
	if err != nil || d < 0 {
		return fmt.Errorf("%q isn't a period such as 90d or 720h", s)
	}
	*k = keepFlag(d)
	return nil
}

// joinCheckWait bounds setup's check that the broker takes the token.
const joinCheckWait = 15 * time.Second

func (c *cli) broker(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "backup":
			return c.brokerBackup(args[1:])
		case "end-host":
			return c.brokerEndHost(args[1:])
		}
	}
	fs := c.flags("broker", "[--listen ADDR] [--keep 90d] [--log FILE] | backup <file> | end-host <host>")
	listen := fs.String("listen", fmt.Sprintf(":%d", standalone.Port), "the address to serve on")
	keep := keepFlag(broker.DefaultRetention)
	fs.Var(&keep, "keep", keepUsage)
	logPath := fs.String("log", "", "append the log to this file, as the service does, instead of standard error")
	follow := fs.String("follow", "", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	return c.serve("broker", *logPath, *follow, func(ctx context.Context, log *slog.Logger) error {
		ln, err := net.Listen("tcp", *listen)
		if err != nil {
			return err
		}
		return standalone.ServeBroker(ctx, ln, log, time.Duration(keep))
	})
}

func (c *cli) brokerBackup(args []string) int {
	fs := c.flags("broker backup", "<file>")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	path, keys, threads, err := standalone.BackupBroker(context.Background(), pos[0])
	if err != nil {
		return c.refuse("broker backup", err)
	}
	return c.answer("broker backup", struct {
		Path    string `json:"path"`
		Threads int    `json:"threads"`
		Keys    string `json:"keys"`
	}{path, threads, keys},
		fmt.Sprintf("backed up %d threads to %s\nIt leaves out the broker's secret and certificate, which a new machine needs for workstations to stay joined: keep a copy of %s too, as you would a password", threads, path, keys))
}

func (c *cli) brokerEndHost(args []string) int {
	fs := c.flags("broker end-host", "<host>")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	sessions, failed, err := standalone.EndHost(context.Background(), pos[0])
	if err != nil {
		return c.refuse("broker end-host", err)
	}
	return c.answer("broker end-host", struct {
		Host     string `json:"host"`
		Sessions int    `json:"sessions"`
		Failed   int    `json:"failed"`
	}{pos[0], sessions, failed},
		fmt.Sprintf("ended %d sessions on %s, and failed %d messages waiting for them, whose senders are told\nIf %s reports again, its sessions are listed again", sessions, pos[0], failed, pos[0]))
}

// brokerServiceFlags are the flags the broker service runs the broker with.
func brokerServiceFlags(keep keepFlag) []string {
	var flags []string
	if time.Duration(keep) != broker.DefaultRetention {
		flags = append(flags, "--keep", keep.String())
	}
	return flags
}

func (c *cli) daemon(args []string) int {
	fs := c.flags("daemon", "[--log FILE]")
	logPath := fs.String("log", "", "append the log to this file, as the service does, instead of standard error")
	follow := fs.String("follow", "", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	return c.serve("daemon", *logPath, *follow, standalone.RunDaemon)
}

// upgradeCheck is how often a service checks the binary it follows; tests shorten it.
var upgradeCheck = 30 * time.Second

// runningBuild is the running binary's build; tests replace it.
var runningBuild = standalone.RunningBuild

// exitUpgraded is a service's exit once the binary it follows is upgraded: not zero, so the
// service manager, which restarts it on failure, starts the upgrade.
const exitUpgraded = 75

// serve runs the broker or the daemon until it is interrupted or stopped. With follow, the binary
// the service was installed from, it stops once an upgrade replaces that binary, and exits
// exitUpgraded.
func (c *cli) serve(command, logPath, follow string, run func(context.Context, *slog.Logger) error) int {
	var out io.Writer = c.stderr
	if logPath != "" {
		f, err := standalone.OpenLog(logPath)
		if err != nil {
			return c.refuse(command, err)
		}
		defer f.Close()
		out = f
		standalone.DetachConsole()
	}
	log := slog.New(slog.NewTextHandler(out, nil))
	// The broker package logs to the default logger.
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var upgraded atomic.Bool
	if follow != "" {
		running, err := runningBuild()
		if err != nil {
			return c.refuse(command, err)
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		go func() {
			if standalone.WaitForUpgrade(ctx, follow, running, upgradeCheck) {
				upgraded.Store(true)
				cancel()
			}
		}()
	}
	err := run(ctx, log)
	if upgraded.Load() {
		if err := standalone.StageUpgrade(command, follow); err != nil {
			log.Error("agentbus "+command+": can't take the upgrade, so restarting on this build", "err", err)
		} else {
			log.Info("agentbus "+command+": the binary was upgraded; restarting onto it", "binary", follow)
		}
		return exitUpgraded
	}
	if err != nil {
		log.Error("agentbus "+command+": stopped", "err", err)
		if logPath != "" {
			return exitRefused
		}
		return c.refuse(command, err)
	}
	return exitOK
}

func (c *cli) refuse(command string, err error) int {
	fmt.Fprintf(c.stderr, "agentbus %s: %v\n", command, err)
	return exitRefused
}

// answer prints v with --json, and text otherwise.
func (c *cli) answer(command string, v any, text string) int {
	if c.json {
		if err := c.printJSON(v); err != nil {
			return c.refuse(command, err)
		}
		return exitOK
	}
	fmt.Fprintln(c.stdout, text)
	return exitOK
}
