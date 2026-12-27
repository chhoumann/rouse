package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"syscall"

	"github.com/chhoumann/rouse/internal/daemon"
)

// version is set at build time with -ldflags "-X main.version=v1.2.3".
var version = "dev"

const usage = `rouse: wake agents on state transitions, not polls.

Usage:
  rouse serve [--config rouse.yaml] [--listen addr] [--unix-socket path] [--db path]
  rouse watch pr <owner/repo#number> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
  rouse watch issue <owner/repo#number> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
  rouse watch run <owner/repo#run_id> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
  rouse watch repo <owner/repo> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
  rouse watch http <url> --field <name=path>... (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
  rouse list [--status S] [--ref <key>] [--json]
  rouse show <id> [--json]
  rouse update <id> --interval <dur> [--json]
  rouse status | routes [--json]
  rouse unwatch <id> [--if-exists] [--json]
  rouse unwatch --ref <key> [--json]
  rouse events [--subject <subject>] [--limit N | --all] [--before <id>] [--after <id>] [--json]
  rouse outbox [list] [--status S] [--limit N | --all] [--before <id>] [--after <id>] [--json]
  rouse outbox retry <id> [--json]
  rouse version | help

Watch options:
  --target <name>                 configured target name (may combine with --webhook-target/--webhook-url)
  --arg k=v                       value passed to the target (repeatable)
  --ref <key>                     external correlation key for lookup, payloads, and cancellation
  --ttl <duration>                auto-expire watch after duration (mutually exclusive with --expires-at)
  --expires-at <RFC3339>          auto-expire watch at timestamp (mutually exclusive with --ttl)
  --interval 60s                  poll interval
  --max-noisy-wakes N             noisy-only wakes allowed between substantive changes (default no limit)
  --noisy f1,f2                   fields whose changes are noisy (replaces default, "" for none)
  --quiet f1,f2                   fields whose changes never wake alone (replaces default, "" for none)
  --ignore f.path~re              drop items of list field f, or entries of map field f, whose path
                                  matches re; f.path=v matches v exactly; a map entry has paths
                                  key and value (repeatable)
  --cooldown 10m                  minimum gap between noisy wakes
  --emit-initial                  wake on the first observation too
  --once-done                     stop after the terminal state (merged/closed PR, closed issue,
                                  completed run); a repo has none, so use --complete-when
  --complete-when f=a,b           stop once field f is a or b (repeatable)
  --field name=path               http: field to extract, a dot path into the response (repeatable)
  --header 'K: V'                 http: request header, sent as written (repeatable)
  --webhook-target <name>         configured webhook target (binds operator credentials and url/url_prefix)
  --webhook-url <url>             callback URL (required for url_prefix targets or allowlisted inline webhooks)
  --webhook-method <M>            POST (default), PUT, or PATCH
  --webhook-header 'K: V'         non-secret static callback header (repeatable)
  --webhook-body <json>           custom JSON callback body (supports {{delivery_id}}, {{event_id}},
                                  {{watch_id}}, {{ref}}, {{subject}}, {{kind}}, {{summary}}, {{at}})
  --webhook-expire-body <json>    custom JSON callback body used on kind:"expired"
  --outage-after 5                poll failures in a row, or how long they go on (10m), before one error wake
  --poll-backoff-max 1h           longest wait between polls during an outage
  --no-verify                     skip the initial poll and register immediately
  --json                          print the API response as JSON

Client commands reach the daemon over $ROUSE_SOCKET (default ~/.rouse/rouse.sock),
or over HTTP when $ROUSE_URL is set, with bearer token $ROUSE_TOKEN.
Exit code 2 means bad usage, 1 that the command failed.
`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		var u usageError
		if errors.As(err, &u) {
			fmt.Fprintf(os.Stderr, "rouse: %v\n\n%s", err, usage)
			os.Exit(2)
		}
		fmt.Fprintf(os.Stderr, "rouse: %v\n", err)
		os.Exit(1)
	}
}

type usageError struct{ error }

func usagef(format string, args ...any) error { return usageError{fmt.Errorf(format, args...)} }

// errHelp asks for the usage text on stdout and exit code 0.
var errHelp = errors.New("help requested")

func run(args []string, out io.Writer) error {
	err := dispatch(args, out)
	if errors.Is(err, errHelp) {
		fmt.Fprint(out, usage)
		return nil
	}
	return err
}

func dispatch(args []string, out io.Writer) error {
	if len(args) == 0 {
		return usagef("missing command")
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "serve":
		return serve(rest)
	case "version":
		fmt.Fprintf(out, "rouse %s (%s %s/%s)\n", buildVersion(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return nil
	case "help", "-h", "-help", "--help":
		return errHelp
	}
	if c, ok := clientCommands[cmd]; ok {
		return c(context.Background(), newClient(), rest, out)
	}
	return usagef("unknown command %q", cmd)
}

func buildVersion() string {
	if version != "dev" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return version
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", "", "config file (default $ROUSE_HOME/rouse.yaml when present)")
	listen := fs.String("listen", "", "TCP address for webhooks and the token-protected API")
	socket := fs.String("unix-socket", "", "Unix socket for the API")
	db := fs.String("db", "", "SQLite database path")
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}

	var cfg daemon.Config
	path := *configPath
	if path == "" {
		if p := filepath.Join(daemon.Home(), "rouse.yaml"); fileExists(p) {
			path = p
		}
	}
	if path != "" {
		var err error
		if cfg, err = daemon.LoadConfig(path); err != nil {
			return err
		}
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *socket != "" {
		cfg.UnixSocket = *socket
	}
	if cfg.UnixSocket == "" {
		cfg.UnixSocket = daemon.DefaultSocket()
	}
	if *db != "" {
		cfg.DB = *db
	}

	d, err := daemon.New(cfg, daemon.Options{Version: buildVersion()})
	if err != nil {
		return err
	}
	if err := d.Listen(); err != nil {
		d.Close()
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The first signal starts a graceful shutdown. A second one ends it at once.
	context.AfterFunc(ctx, stop)
	return d.Serve(ctx)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func parseFlags(fs *flag.FlagSet, args []string, want int) ([]string, error) {
	return parseFlagsRange(fs, args, want, want)
}

func parseFlagsRange(fs *flag.FlagSet, args []string, minPos, maxPos int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
			return nil, errHelp
		} else if err != nil {
			return nil, usageError{err}
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(pos) < minPos || len(pos) > maxPos {
		if minPos == maxPos {
			return nil, usagef("%s: want %d argument(s), got %d", fs.Name(), minPos, len(pos))
		}
		return nil, usagef("%s: got %d argument(s)", fs.Name(), len(pos))
	}
	return pos, nil
}
