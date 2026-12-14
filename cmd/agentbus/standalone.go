package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/awojtas/agentbus/v2/internal/standalone"
)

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
		fs := c.flags("broker", "[--listen ADDR] [--log FILE]")
		listen := fs.String("listen", fmt.Sprintf(":%d", standalone.Port), "the address to serve on")
		logPath := fs.String("log", "", "append the log to this file, as the service does, instead of standard error")
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		return c.serve("broker", *logPath, func(ctx context.Context, log *slog.Logger) error {
			ln, err := net.Listen("tcp", *listen)
			if err != nil {
				return err
			}
			return standalone.ServeBroker(ctx, ln, log)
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
		fs := c.flags("broker install", "[--listen ADDR]")
		listen := fs.String("listen", "", "the address to serve on (default :7300)")
		if _, code := c.parse(fs, args, 0); code >= 0 {
			return code
		}
		var flags []string
		if *listen != "" {
			flags = []string{"--listen", *listen}
		}
		return c.install("broker", flags)
	case "uninstall":
		return c.uninstall("broker", args)
	}
	fmt.Fprintf(c.stderr, "agentbus broker: unknown subcommand %q\n\n%s", sub, usage)
	return exitUsage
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
