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
	"syscall"
	"time"

	"github.com/awojtas/agentbus/v2/broker"
	"github.com/awojtas/agentbus/v2/internal/standalone"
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

// joinCheckWait bounds `daemon join`'s check that the broker takes the token.
const joinCheckWait = 15 * time.Second

// subcommand splits off a leading word that isn't a flag.
func subcommand(args []string) (string, []string) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return args[0], args[1:]
	}
	return "", args
}

func (c *cli) broker(args []string) int {
	sub, args := subcommand(args)
	switch sub {
	case "":
		fs := c.flags("broker", "[--listen ADDR] [--keep 90d] [--log FILE]")
		listen := fs.String("listen", fmt.Sprintf(":%d", standalone.Port), "the address to serve on")
		keep := keepFlag(broker.DefaultRetention)
		fs.Var(&keep, "keep", keepUsage)
		logPath := fs.String("log", "", "append the log to this file, as the service does, instead of standard error")
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		return c.serve("broker", *logPath, func(ctx context.Context, log *slog.Logger) error {
			ln, err := net.Listen("tcp", *listen)
			if err != nil {
				return err
			}
			return standalone.ServeBroker(ctx, ln, log, time.Duration(keep))
		})
	case "token":
		fs := c.flags("broker token", "[--url URL]")
		u := fs.String("url", "", fmt.Sprintf("the URL daemons reach this broker at (default https://<this machine's name>:%d)", standalone.Port))
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		if *u == "" {
			h, err := os.Hostname()
			if err != nil {
				return c.refuse("broker token", err)
			}
			*u = fmt.Sprintf("https://%s:%d", h, standalone.Port)
		}
		j, err := standalone.BrokerJoin(*u)
		if err != nil {
			return c.refuse("broker token", err)
		}
		return c.answer("broker token", map[string]string{"token": j.String()}, j.String())
	case "install":
		fs := c.flags("broker install", "[--listen ADDR] [--keep 90d]")
		listen := fs.String("listen", "", "the address to serve on (default :7300)")
		keep := keepFlag(broker.DefaultRetention)
		fs.Var(&keep, "keep", keepUsage)
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		return c.install("broker", brokerServiceFlags(*listen, keep))
	case "uninstall":
		return c.uninstall("broker", args)
	}
	fmt.Fprintf(c.stderr, "agentbus broker: unknown subcommand %q\n\n%s", sub, usage)
	return exitUsage
}

// brokerServiceFlags are the flags `broker install` runs the broker with: those it was given.
func brokerServiceFlags(listen string, keep keepFlag) []string {
	var flags []string
	if listen != "" {
		flags = []string{"--listen", listen}
	}
	if time.Duration(keep) != broker.DefaultRetention {
		flags = append(flags, "--keep", keep.String())
	}
	return flags
}

func (c *cli) daemon(args []string) int {
	sub, args := subcommand(args)
	switch sub {
	case "":
		fs := c.flags("daemon", "[--log FILE]")
		logPath := fs.String("log", "", "append the log to this file, as the service does, instead of standard error")
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		return c.serve("daemon", *logPath, standalone.RunDaemon)
	case "join":
		fs := c.flags("daemon join", "[--host NAME] <token>")
		host := fs.String("host", "", "the name this workstation's sessions are listed under (default: this machine's name)")
		pos, code := c.parse(fs, args, 1)
		if code >= 0 {
			return code
		}
		j, err := standalone.ParseJoin(pos[0])
		if err != nil {
			return c.refuse("daemon join", err)
		}
		if *host == "" {
			if *host, err = standalone.HostName(); err != nil {
				return c.refuse("daemon join", err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), joinCheckWait)
		defer cancel()
		if err := standalone.Check(ctx, j); err != nil {
			return c.refuse("daemon join", fmt.Errorf("the broker at %s didn't take the token: %w", j.URL, err))
		}
		if err := standalone.SaveDaemon(standalone.DaemonConfig{Host: *host, Join: j}); err != nil {
			return c.refuse("daemon join", err)
		}
		return c.answer("daemon join", map[string]string{"host": *host, "url": j.URL},
			fmt.Sprintf("Joined %s as %s. Start the daemon with `agentbus daemon install`, or restart it if it is running.", j.URL, *host))
	case "install":
		fs := c.flags("daemon install", "")
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		if _, err := standalone.LoadDaemon(); err != nil {
			return c.refuse("daemon install", err)
		}
		return c.install("daemon", nil)
	case "uninstall":
		return c.uninstall("daemon", args)
	}
	fmt.Fprintf(c.stderr, "agentbus daemon: unknown subcommand %q\n\n%s", sub, usage)
	return exitUsage
}

// serve runs the broker or the daemon until it is interrupted or stopped.
func (c *cli) serve(command, logPath string, run func(context.Context, *slog.Logger) error) int {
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
	if err := run(ctx, log); err != nil {
		log.Error("agentbus "+command+": stopped", "err", err)
		if logPath != "" {
			return exitRefused
		}
		return c.refuse(command, err)
	}
	return exitOK
}

func (c *cli) install(command string, flags []string) int {
	where, err := standalone.InstallService(command, flags)
	if err != nil {
		return c.refuse(command+" install", err)
	}
	text := fmt.Sprintf("Installed and started %s.", where)
	if command == "broker" {
		text += " Run `agentbus broker token` for the token each workstation joins with."
	}
	return c.answer(command+" install", map[string]string{"service": where}, text)
}

func (c *cli) uninstall(command string, args []string) int {
	fs := c.flags(command+" uninstall", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	if err := standalone.UninstallService(command); err != nil {
		return c.refuse(command+" uninstall", err)
	}
	return c.answer(command+" uninstall", map[string]string{}, "Stopped and removed "+standalone.ServiceName(command)+", if it was installed.")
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
